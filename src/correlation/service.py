"""Streaming correlator: Kafka `alarms` -> incidents in Postgres (milestone 3, step 7).

    python -m correlation.service        # in the detector image: make correlate

Per replay run it keeps the *pending* alarms, those not yet in a final incident:
- **shown while open (milestone 16):** once the run's alarms and the detector have both been quiet
  for `idle_flush_seconds` (a live feed between two intervals, or a replay's end), every pending
  incident is stored as it stands at the last telemetry interval (no report or event dated
  later), and looked at again at every later interval until it settles: an alarm, a field report
  or a late row can change it. One that later alarms merge into another is withdrawn;
- **final:** an incident settled `lateness_intervals` (`service.yaml`) ago is never regrouped
  again: alarms arrive out of order, and one finished earlier could still gain an earlier first
  alarm (a new ID). While alarms still stream in (a fast replay) only final incidents are stored,
  and "ago" counts from the run's latest alarm, since telemetry runs ahead of the detector;
- **a human's incident is frozen (Rule 4):** once an operator has acted on an incident it is
  never changed or withdrawn; later alarms open another. Its alarms still count when their group
  is formed and split by cause, and are only then taken out, so its neighbours do not change; the
  one that gets the rest of its cause names it (`Correlated.continues`);
- **evidence first:** an incident is ranked once `telemetry_raw` holds every row of its span
  (`rank.evidence_window`; the sink can lag), or after `evidence_wait_seconds` with the rows
  present, the gap recorded as a violation.
**Labels (M4 Step 5):** each incident is labeled as it is written, by the classifier that was
`classifier@champion` when the service started (pinned: the alias moving later changes nothing
until a restart; none registered: incidents are written unlabeled). Its features come from the
same evidence rows its ranking used, and its field reports (SYNTHETIC) from Postgres
`field_reports`, attached by place and time (`common.reports.reports_for`); their text is stored
as `reported_description`. The replay logs a run's reports before its telemetry, but a settled
incident's attach window (`ATTACH_MARGIN` past its last alarm) has passed in data time when it
is written (`settle` = 6 intervals = the margin); only one written unsettled at a run's finish
may see a report stamped after the run's last interval, as offline labeling does.
Grouping, splitting by cause and ranking are `correlation.group` / `split` / `rank`, as offline
(`correlation.pipeline`); evidence is read from Postgres `telemetry_raw` / `change_events` as
`readonly`, against the fitted reference packaged with each incident's detector version.
Incidents and `incident_alarms` are upserted as `pipeline_writer` (deterministic IDs; a
withdrawn incident keeps its row, marked, without alarms), with one
`correlator_heartbeats` row per batch. Kafka offsets are committed only once Postgres `alarms`
holds every alarm consumed so far (the detector stores an alarm after sending it), and at start
every run with alarms not yet in an incident is rebuilt from Postgres: a restart loses nothing.
Incidents open only from detector output (Rule 6); topology and faults on injected replays are
SYNTHETIC.
"""

from __future__ import annotations

import dataclasses
import logging
import sys
import uuid
from collections.abc import Callable, Iterable, Sequence
from dataclasses import astuple, dataclass, field, fields
from datetime import UTC, datetime, timedelta
from functools import cache
from importlib.resources import files
from pathlib import Path
from typing import Any, Protocol

import polars as pl
from psycopg import sql
from psycopg.types.json import Jsonb
from pydantic import PositiveFloat, PositiveInt, ValidationError

from classification.label import UNLABELED, Label, Labeled, Labeler, label
from classification.model import ClassifierModel
from common import alarms, kafka, process
from common.alarms import AlarmMessage
from common.changes import ChangeEvent
from common.db import DbConfigError, DbSettings, Role, insert_into
from common.domain.loader import FrozenModel, read_config
from common.power import PowerEvent, PowerKind
from common.reports import FieldReport
from common.telemetry import INTERVAL
from correlation import evidence
from correlation.config import Settings, correlator_version, load_settings
from correlation.group import Incident, group, is_settled, part
from correlation.pipeline import Correlated
from correlation.rank import EvidenceWindow, Inputs, evidence_window, rank
from correlation.split import split
from producer.topology import Index, index_from_db
from streaming import features

log = logging.getLogger("correlation.service")

GROUP_ID = "correlator"
MODEL_CACHE = "/models-cache"  # the Compose volume `model-cache` (`tracking.local_copy`)


class ServiceConfig(FrozenModel):
    lateness_intervals: PositiveInt
    idle_flush_seconds: PositiveFloat
    evidence_wait_seconds: PositiveFloat
    batch_size: PositiveInt
    poll_timeout_seconds: PositiveFloat


@cache
def load_service_config() -> ServiceConfig:
    return read_config(ServiceConfig, files("correlation").joinpath("service.yaml"))


@dataclass(frozen=True)
class Heartbeat:  # one `correlator_heartbeats` row (its columns, in order)
    job_id: str
    batch_id: int
    correlator_version: str
    alarms_read: int
    incidents_written: int
    alarms_pending: int


@dataclass(frozen=True)
class Shown:
    """A stored incident that is not closed, as stored."""

    alarm_ids: frozenset[str]
    settled: bool
    stored: Labeled | None = None  # None: stored before a restart


@dataclass(frozen=True)
class Resumed:
    """A run as stored. An incident is closed once final or acted on by a human."""

    pending: list[AlarmMessage]  # in no closed incident
    closed: set[str]  # the IDs of those that are
    frozen: list[AlarmMessage]  # of the closed: in an incident a human acted on before it was final
    shown: dict[str, Shown]  # the incidents still open to change
    holder: dict[str, str]  # alarm ID of `frozen` -> the incident a human acted on


@dataclass(frozen=True)
class Update:
    """One change of the stored incidents: `incidents` are new or replace their stored version,
    `withdrawn` no longer exist (their alarms are in other incidents), `final` will not change."""

    incidents: Sequence[Labeled]
    withdrawn: frozenset[str]
    final: frozenset[str]


class Store(Protocol):
    """Postgres as the correlator sees it (`PgStore`; fakes in unit tests)."""

    def open_runs(self, version: str) -> list[str]:
        """Runs with stored alarms not yet in a final incident of `version`."""
        ...

    def resume(self, run: str, version: str) -> Resumed:
        """What is stored of the run under `version`."""
        ...

    def decided(self, incident_ids: Iterable[str]) -> set[str]:
        """Those among `incident_ids` a human has acted on."""
        ...

    def stored_ids(self, alarm_ids: Iterable[str]) -> set[str]:
        """The IDs among `alarm_ids` that Postgres `alarms` holds."""
        ...

    def evidence_rows(self, run: str, window: EvidenceWindow) -> pl.DataFrame:
        """`telemetry_raw` rows (`telemetry.ROW_SCHEMA`) of the window's cells and times."""
        ...

    def changes(self, run: str) -> tuple[ChangeEvent, ...]: ...
    def power(self, run: str) -> tuple[PowerEvent, ...]: ...
    def reports(self, run: str) -> tuple[FieldReport, ...]: ...

    def last_interval(self, run: str) -> datetime | None:
        """The run's latest telemetry interval stored."""
        ...

    def detector_busy_at(self) -> datetime | None:
        """When the detector last scored rows (its latest heartbeat with rows)."""
        ...

    def write(self, update: Update) -> bool:
        """Store the update as one; False, and nothing stored, if a human acted on one of the
        incidents it changes meanwhile."""
        ...

    def heartbeat(self, beat: Heartbeat) -> None: ...


@dataclass
class RunState:
    latest: datetime  # the latest alarm interval seen
    last_alarm_at: datetime  # wall clock of the last new alarm
    pending: dict[str, AlarmMessage] = field(default_factory=dict)
    closed: set[str] = field(default_factory=set)  # alarm IDs in closed incidents
    frozen: dict[str, AlarmMessage] = field(default_factory=dict)  # as `Resumed.frozen`
    holder: dict[str, str] = field(default_factory=dict)  # as `Resumed.holder`
    shown: dict[str, Shown] = field(default_factory=dict)  # stored, not closed
    waiting_since: datetime | None = None  # an incident has waited for evidence since then
    polled: tuple[object, ...] | None = None  # what the last look was based on
    reached: tuple[int, datetime] | None = None  # (alarms taken, telemetry) stored when quiet

    def put(self, a: AlarmMessage) -> None:
        self.pending[a.alarm_id] = a
        self.latest = max(self.latest, a.interval_start)

    def taken(self) -> int:
        """How many alarms the run has: grows with each new one."""
        return len(self.pending) + len(self.closed)

    def unstored(self) -> int:
        """How many pending alarms are in no stored incident."""
        return len(self.pending) - sum(len(s.alarm_ids) for s in self.shown.values())

    def close(self, alarm_ids: Iterable[str]) -> None:
        """These alarms' incidents are final: they are never regrouped."""
        for a in alarm_ids:
            self.pending.pop(a, None)
            self.frozen.pop(a, None)
            self.holder.pop(a, None)
            self.closed.add(a)

    def freeze(self, incident_id: str) -> None:
        """Rule 4: a human acted on this incident. Its alarms still link others in time."""
        for a in self.shown.pop(incident_id).alarm_ids:
            self.frozen[a] = self.pending.pop(a)
            self.holder[a] = incident_id
            self.closed.add(a)

    def shown_in(self, group: Incident) -> list[str]:
        """The stored incidents that hold any of the group's alarms."""
        mine = set(group.alarm_ids)
        return [i for i, s in self.shown.items() if not mine.isdisjoint(s.alarm_ids)]

    def settled_as_stored(self, group: Incident) -> bool:
        """Whether the group is stored settled, with the same alarms (those a human's incident
        holds aside): nothing can change it but an alarm."""
        parts = [self.shown[i] for i in self.shown_in(group)]
        held = frozenset[str]().union(*(p.alarm_ids for p in parts))
        return held == self.pending.keys() & set(group.alarm_ids) and all(p.settled for p in parts)


@dataclass(frozen=True)
class Groups:
    """A run's alarms grouped as of `until`: every group with a pending alarm, whole (it may also
    hold alarms of a human's incident)."""

    until: datetime
    incidents: list[Incident]
    over: frozenset[str]  # the alarms of every group settled at the final margin


class Correlator:
    """The service's state and decisions, without Kafka or Postgres (`Store`). `spec_of` maps a
    detector version to its package's feature spec (fitted reference + feature config);
    `labeler` labels each incident written (None: written unlabeled)."""

    def __init__(
        self,
        store: Store,
        index: Index,
        spec_of: Callable[[str], features.Spec],
        *,
        settings: Settings,
        labeler: Labeler | None = None,
        clock: Callable[[], datetime] = lambda: datetime.now(UTC),
    ) -> None:
        self.store, self.index, self.settings, self.clock = store, index, settings, clock
        self.labeler = labeler
        self.version = correlator_version(settings)
        self.runs: dict[str, RunState] = {}
        self._spec_of = cache(spec_of)  # a version's package never changes

    def rebuild(self) -> int:
        """Load every run with stored alarms not yet in a final incident (at start); returns how
        many alarms are in no stored incident."""
        for run in self.store.open_runs(self.version):
            self._load(run, None)
        return self.pending()

    def add(self, messages: Iterable[AlarmMessage]) -> int:
        """Take new alarms (repeats and already-written ones are dropped); returns how many."""
        added = 0
        for m in messages:
            state = self.runs.get(m.replay_run_id) or self._load(m.replay_run_id, m.interval_start)
            if m.alarm_id in state.closed or m.alarm_id in state.pending:
                continue
            state.put(m)
            state.last_alarm_at = self.clock()
            added += 1
        return added

    def _load(self, run: str, first: datetime | None) -> RunState:
        """A run's state from Postgres."""
        stored = self.store.resume(run, self.version)
        latest = max((a.interval_start for a in stored.pending), default=first)
        if latest is None:  # an open run always has a stored alarm
            raise RuntimeError(f"run {run}: no alarm to start from")
        state = self.runs[run] = RunState(
            latest,
            self.clock(),
            closed=stored.closed,
            frozen={a.alarm_id: a for a in stored.frozen},
            holder=stored.holder,
            shown=stored.shown,
        )
        for a in stored.pending:
            state.put(a)
        reached = self.store.last_interval(run)
        if reached is not None and not state.unstored():  # stored as it is: wait for news
            state.reached = (state.taken(), max(reached, latest))
        return state

    def due(self, cfg: ServiceConfig) -> list[Labeled]:
        """Store what is new now and return the incidents stored: of a run quiet (with the
        detector) for `idle_flush_seconds` every pending incident that changed, as of its last
        telemetry interval; of any other run only those final at its watermark."""
        now, idle = self.clock(), timedelta(seconds=cfg.idle_flush_seconds)
        busy = self.store.detector_busy_at()
        detector_idle = busy is None or now - busy >= idle
        out: list[Labeled] = []
        for run, state in self.runs.items():
            quiet = detector_idle and now - state.last_alarm_at >= idle
            look = (quiet, state.taken(), busy if quiet else None)
            if not state.pending or state.polled == look:
                continue  # no alarm, and no telemetry scored, since the last look
            for i in self.store.decided(state.shown) if state.shown else ():
                state.freeze(i)
            stored, complete = (self._quiet if quiet else self._streaming)(run, state, cfg)
            state.polled = look if complete else None  # None: look again at the next poll
            out += stored
        return out

    def _quiet(self, run: str, state: RunState, cfg: ServiceConfig) -> tuple[list[Labeled], bool]:
        """Every incident, as of the last telemetry interval."""
        until = max(self.store.last_interval(run) or state.latest, state.latest)
        reached = (state.taken(), until)
        if state.reached == reached:
            return [], True
        late = cfg.lateness_intervals * INTERVAL
        groups = self._grouped(state, until, final_at=until - late)
        stored, complete = self._store(groups, run, state, cfg)
        if complete:
            state.reached = reached
        return stored, complete

    def _streaming(
        self, run: str, state: RunState, cfg: ServiceConfig
    ) -> tuple[list[Labeled], bool]:
        """Only the incidents final at the watermark: alarms are out of order, and telemetry
        runs ahead of them."""
        watermark = state.latest - cfg.lateness_intervals * INTERVAL
        groups = self._grouped(state, watermark, final_at=watermark)
        final = [g for g in groups.incidents if groups.over.issuperset(g.alarm_ids)]
        return self._store(dataclasses.replace(groups, incidents=final), run, state, cfg)

    def _grouped(self, state: RunState, until: datetime, *, final_at: datetime) -> Groups:
        every = (*state.pending.values(), *state.frozen.values())
        known = [a for a in every if a.interval_start <= until]
        groups = group(known, self.index, settings=self.settings, until=until) if known else []
        incidents: list[Incident] = []
        over: set[str] = set()
        for g in groups:
            if is_settled(g.updated_at, final_at, self.settings):
                over.update(g.alarm_ids)
            if not state.pending.keys().isdisjoint(g.alarm_ids):
                incidents.append(g)
        return Groups(until, incidents, frozenset(over))

    def _store(
        self, groups: Groups, run: str, state: RunState, cfg: ServiceConfig
    ) -> tuple[list[Labeled], bool]:
        """Rank, label and store the incidents that changed, withdraw those they replace, and
        close those that are over. Returns the incidents stored, and whether that was all: not
        if one still waits for its evidence, or a human acted on one meanwhile (then nothing is
        stored)."""
        open_ = [g for g in groups.incidents if not state.settled_as_stored(g)]
        reports = [r for r in self.store.reports(run) if r.reported_at < groups.until + INTERVAL]
        ranked, waiting = self._evidenced(open_, groups.until, run, state, cfg)
        # Labeled before anything changes: a failed report read or prediction leaves the state
        # as Postgres has it.
        labeled = label(ranked, reports, self.labeler) if ranked else []
        replaced = {i for g in open_ if g.incident_id not in waiting for i in state.shown_in(g)}
        now = {
            (i := w.correlated.incident).incident_id: Shown(frozenset(i.alarm_ids), i.settled, w)
            for w in labeled
        }
        shown = {i: s for i, s in state.shown.items() if i not in replaced} | now
        over = groups.over - {a for g in open_ if g.incident_id in waiting for a in g.alarm_ids}
        final = {i for i, s in shown.items() if s.alarm_ids <= over}
        changed = [w for i, s in now.items() if state.shown.get(i) != s and (w := s.stored)]
        withdrawn = frozenset(replaced - now.keys())
        if (changed or final or withdrawn) and not self.store.write(
            Update(changed, withdrawn, frozenset(final))
        ):
            return [], False
        state.shown = {i: s for i, s in shown.items() if i not in final}
        state.close(over)
        return changed, not waiting

    def _evidenced(
        self,
        groups: Sequence[Incident],
        until: datetime,
        run: str,
        state: RunState,
        cfg: ServiceConfig,
    ) -> tuple[list[tuple[Correlated, Inputs]], set[str]]:
        """The `groups` split by cause and ranked, and the IDs of those that wait: their span
        lacks telemetry rows, for up to `evidence_wait_seconds`. Changes and power events
        dated after `until` are not known yet."""
        if not groups:
            return [], set()
        windows = [evidence_window(g, self.index) for g in groups]
        frames = [self.store.evidence_rows(run, w) for w in windows]
        gaps = [_missing(f, w) for f, w in zip(frames, windows, strict=True)]
        now = self.clock()
        if any(gaps):
            state.waiting_since = state.waiting_since or now
        waited = state.waiting_since is not None and now - state.waiting_since >= timedelta(
            seconds=cfg.evidence_wait_seconds
        )
        known = until + INTERVAL
        changes = tuple(c for c in self.store.changes(run) if c.applied_at < known)
        power = tuple(p for p in self.store.power(run) if p.sent_at < known)
        ranked: list[tuple[Correlated, Inputs]] = []
        waiting: set[str] = set()
        for g, frame, gap in zip(groups, frames, gaps, strict=True):
            if gap and not waited:
                waiting.add(g.incident_id)  # its evidence may still come
                continue
            spec = self._spec_of(g.detector_model_version)
            ev = evidence.frame(frame, spec.reference, spec.config)
            inputs = Inputs(self.index, ev, changes, self.settings, power)
            ranked += [(c, inputs) for c in self._ranked(g, state, inputs, gap)]
        if not waiting:
            state.waiting_since = None
        return ranked, waiting

    def _ranked(self, inc: Incident, state: RunState, inputs: Inputs, gap: int) -> list[Correlated]:
        """`inc` split by cause, each part ranked; a `gap` in its evidence is noted on each. Of a
        part that holds alarms of a human's incident, only the others are kept, ranked alone; they
        continue the incident that holds the latest of the taken ones."""
        members = [state.pending.get(a) or state.frozen[a] for a in inc.alarm_ids]
        note = f"evidence incomplete: {gap} telemetry rows of the incident's span missing"
        notes = (note,) if gap else ()
        out = []
        for i, r in split(inc, members, inputs):
            mine = [state.pending[a] for a in i.alarm_ids if a in state.pending]
            if not mine:
                continue
            held = [state.holder[a] for a in i.alarm_ids if a in state.holder]
            if held:
                i = part(i, mine, self.index)
                r = rank(i, mine, inputs)
            noted = dataclasses.replace(r, violations=(*r.violations, *notes))
            out.append(Correlated(i, noted, held[-1] if held else None))
        return out

    def pending(self) -> int:
        """Alarms in no stored incident."""
        return sum(s.unstored() for s in self.runs.values())


def load_labeler(client: Any, version: str, *, cache: Path) -> Labeler:
    """Registered classifier version `version`, from its local copy under `cache`
    (`tracking.load_python_model`). Raises ValueError if it is not a classifier."""
    from models import tracking

    model = tracking.load_python_model(client, tracking.CLASSIFIER, version, cache=cache)
    if not isinstance(model, ClassifierModel):
        raise ValueError(f"{tracking.CLASSIFIER} version {version} is not a fault classifier")
    return Labeler(model.classifier, alarms.model_version(tracking.CLASSIFIER, version))


def _missing(rows: pl.DataFrame, w: EvidenceWindow) -> int:
    """How many cell-interval rows of the incident's span `rows` lack: the replay sends each
    cell and interval, gaps included, so a missing row is late or lost (the lookback before the
    span may predate the run, so it is not required)."""
    span = (w.end - w.span_start) // INTERVAL + 1
    have = rows.filter(pl.col("interval_start") >= w.span_start).height
    return max(0, len(w.cells) * span - have)


# --- Kafka loop -----------------------------------------------------------------------------


def parse(batch: Sequence[kafka.Message]) -> list[AlarmMessage]:
    """The batch's valid alarms; an invalid one is logged and skipped (the detector validated
    it before sending, so this means a foreign producer)."""
    out = []
    for msg in batch:
        value = msg.value()
        if msg.error() is not None or value is None:
            continue
        try:
            out.append(AlarmMessage.model_validate_json(value))
        except ValidationError as exc:
            log.warning("skipping an invalid alarm message: %s", exc.errors()[0]["msg"])
    return out


def serve(
    consumer: kafka.Consumer,
    correlator: Correlator,
    cfg: ServiceConfig,
    *,
    stop: Callable[[], bool] = lambda: False,
) -> int:
    """Consume until `stop()`: take each batch's alarms, write what is final, commit the
    offsets once Postgres holds every alarm consumed (else the commit waits for a later poll: a
    crash before it re-delivers them), then beat. Returns the number of heartbeats written."""
    job_id, beats = str(uuid.uuid4()), 0
    unconfirmed: set[str] = set()  # consumed, not yet seen in Postgres `alarms`
    uncommitted = False
    try:
        while not stop():
            batch = consumer.consume(num_messages=cfg.batch_size, timeout=cfg.poll_timeout_seconds)
            parsed = parse(batch)
            unconfirmed.update(m.alarm_id for m in parsed)
            uncommitted |= bool(batch)
            read = correlator.add(parsed)
            written = correlator.due(cfg)
            confirmed: set[str] = set()
            if uncommitted:
                confirmed = correlator.store.stored_ids(unconfirmed)
                unconfirmed -= confirmed
                if not unconfirmed:
                    consumer.commit(asynchronous=False)
                    uncommitted = False
            # A beat when Postgres confirms consumed alarms too: the detector stores an alarm
            # after sending it, so the beat of the batch that read it can precede its
            # `stored_at`; this one follows it, even if another alarm of the batch is never
            # stored (what the dead-correlator alert compares, common/grafana.py).
            if batch or written or confirmed:
                pending = correlator.pending()
                beat = Heartbeat(job_id, beats, correlator.version, read, len(written), pending)
                correlator.store.heartbeat(beat)
                beats += 1
    finally:
        consumer.close()
    return beats


# --- Postgres -------------------------------------------------------------------------------

_ALARM_COLUMNS = tuple(f for f in AlarmMessage.model_fields if f != "schema_version")
_INCIDENT_COLUMNS = (
    "incident_id", "replay_run_id", "opened_at", "updated_at", "settled", "affected_cells",
    "root_node_id", "root_node_level", "root_candidates", "constraint_violations",
    "detector_model_version", "correlator_version", "reported_description", "final",
    "continues_incident_id", *Label.STORED,
)  # fmt: skip
_FIXED = ("incident_id", "replay_run_id", "opened_at", "detector_model_version")  # by the ID
_STATE = ("settled", "final")  # of the record, not of what it says
_CONTENT = [
    c for c in _INCIDENT_COLUMNS if c not in (*_FIXED, *_STATE, "correlator_version")
]  # fmt: skip


def _columns(template: str, names: Iterable[str]) -> sql.Composed:
    return sql.SQL(", ").join(sql.SQL(template).format(sql.Identifier(c)) for c in names)


# `stored_at` moves only when the incident says something else: an operator's click and an agent
# draft stay good while it merely settles.
_UPSERT_INCIDENT = insert_into("incidents", _INCIDENT_COLUMNS) + sql.SQL(
    " ON CONFLICT (incident_id) DO UPDATE SET {}, withdrawn = false, "
    "stored_at = CASE WHEN ({}) IS DISTINCT FROM ({}) OR incidents.withdrawn "
    "THEN now() ELSE incidents.stored_at END"
).format(
    _columns("{0} = EXCLUDED.{0}", (*_CONTENT, *_STATE)),
    _columns("incidents.{}", _CONTENT),
    _columns("EXCLUDED.{}", _CONTENT),
)
# Locked until the update commits, so an operator acts on it either before (and it stays as it
# is) or after (and `console.actions` sees that it changed).
_LOCK = (
    "SELECT human_decision_by FROM incidents WHERE incident_id = ANY(%s) "
    "ORDER BY incident_id FOR UPDATE"
)
_INSERT_LINK = insert_into(
    "incident_alarms", ("incident_id", "correlator_version", "alarm_id")
) + sql.SQL(" ON CONFLICT DO NOTHING")
_INSERT_HEARTBEAT = insert_into(
    "correlator_heartbeats", [f.name for f in fields(Heartbeat)]
) + sql.SQL(" ON CONFLICT DO NOTHING")
_SELECT_ALARMS = sql.SQL("SELECT {} FROM alarms WHERE replay_run_id = %s").format(
    sql.SQL(", ").join(map(sql.Identifier, _ALARM_COLUMNS))
)
_WRITTEN = (  # a run's alarms already in an incident of a correlator version
    "SELECT ia.alarm_id FROM incident_alarms ia JOIN alarms a USING (alarm_id) "
    "WHERE ia.correlator_version = %s AND a.replay_run_id = %s"
)
_STORED = (
    "SELECT i.incident_id, i.settled, i.final, i.human_decision_by IS NOT NULL, "
    "array_agg(ia.alarm_id) FROM incidents i "
    "JOIN incident_alarms ia USING (incident_id, correlator_version) "
    "WHERE i.correlator_version = %s AND i.replay_run_id = %s GROUP BY i.incident_id"
)
_OPEN_RUNS = (
    "SELECT DISTINCT a.replay_run_id FROM alarms a WHERE NOT EXISTS ("
    "SELECT 1 FROM incident_alarms ia JOIN incidents i USING (incident_id) "
    "WHERE ia.alarm_id = a.alarm_id AND ia.correlator_version = %s "
    "AND (i.final OR i.human_decision_by IS NOT NULL)) ORDER BY 1"
)


class PgStore:
    """`Store` on Postgres: reads as `readonly`, writes as `pipeline_writer`; fixed queries,
    parameters only."""

    def __init__(self, reader: Any, writer: Any) -> None:
        self.reader, self.writer = reader, writer

    def open_runs(self, version: str) -> list[str]:
        rows = self.reader.execute(_OPEN_RUNS, (version,))
        return [r[0] for r in rows]

    def alarms(self, run: str) -> list[AlarmMessage]:
        """Every stored alarm of `run`."""
        rows = self.reader.execute(_SELECT_ALARMS, (run,)).fetchall()
        return [AlarmMessage(**dict(zip(_ALARM_COLUMNS, r, strict=True))) for r in rows]

    def resume(self, run: str, version: str) -> Resumed:
        final: set[str] = set()
        human: dict[str, str] = {}
        shown: dict[str, Shown] = {}
        for i, settled, is_final, decided, ids in self.reader.execute(_STORED, (version, run)):
            if is_final:
                final.update(ids)
            elif decided:
                human.update(dict.fromkeys(ids, i))
            else:
                shown[i] = Shown(frozenset(ids), settled)
        alarms_, closed = self.alarms(run), final | human.keys()
        return Resumed(
            pending=[a for a in alarms_ if a.alarm_id not in closed],
            closed=closed,
            frozen=[a for a in alarms_ if a.alarm_id in human],
            shown=shown,
            holder=human,
        )

    def decided(self, incident_ids: Iterable[str]) -> set[str]:
        rows = self.reader.execute(
            "SELECT incident_id FROM incidents "
            "WHERE incident_id = ANY(%s) AND human_decision_by IS NOT NULL",
            (list(incident_ids),),
        )
        return {r[0] for r in rows}

    def unwritten(self, run: str, version: str) -> tuple[list[AlarmMessage], set[str]]:
        """The run's stored alarms in no incident of `version`, and the IDs of those in one."""
        written = {r[0] for r in self.reader.execute(_WRITTEN, (version, run))}
        return [a for a in self.alarms(run) if a.alarm_id not in written], written

    def stored_ids(self, alarm_ids: Iterable[str]) -> set[str]:
        ids = list(alarm_ids)
        if not ids:
            return set()
        rows = self.reader.execute("SELECT alarm_id FROM alarms WHERE alarm_id = ANY(%s)", (ids,))
        return {r[0] for r in rows}

    def evidence_rows(self, run: str, window: EvidenceWindow) -> pl.DataFrame:
        return evidence.telemetry_rows(self.reader, run, window.cells, window.start, window.end)

    def changes(self, run: str) -> tuple[ChangeEvent, ...]:
        rows = self.reader.execute(
            "SELECT change_id, site_id, applied_at FROM change_events WHERE replay_run_id = %s",
            (run,),
        )
        return tuple(ChangeEvent(*r) for r in rows)

    def power(self, run: str) -> tuple[PowerEvent, ...]:
        rows = self.reader.execute(
            "SELECT event_id, site_id, sent_at, kind FROM power_events WHERE replay_run_id = %s",
            (run,),
        )
        return tuple(PowerEvent(n, site, at, PowerKind(kind)) for n, site, at, kind in rows)

    def reports(self, run: str) -> tuple[FieldReport, ...]:
        rows = self.reader.execute(
            "SELECT report_id, site_id, reported_at, text FROM field_reports "
            "WHERE replay_run_id = %s",
            (run,),
        )
        return tuple(FieldReport(*r) for r in rows)

    def last_interval(self, run: str) -> datetime | None:
        row = self.reader.execute(
            "SELECT max(interval_start) FROM telemetry_raw WHERE replay_run_id = %s", (run,)
        ).fetchone()  # an aggregate: always one row
        return row[0]  # type: ignore[no-any-return]

    def detector_busy_at(self) -> datetime | None:
        row = self.reader.execute(
            "SELECT max(at) FROM detector_heartbeats WHERE rows_scored > 0"
        ).fetchone()
        return row[0]  # type: ignore[no-any-return]

    def write(self, update: Update) -> bool:
        changed = [w.correlated.incident.incident_id for w in update.incidents]
        withdrawn = list(update.withdrawn)
        with self.writer.transaction():
            touched = [*changed, *withdrawn, *update.final]
            if any(r[0] is not None for r in self.writer.execute(_LOCK, (touched,)).fetchall()):
                return False
            self.writer.execute(  # before the inserts: an alarm is in one incident at a time
                "DELETE FROM incident_alarms WHERE incident_id = ANY(%s)", (changed + withdrawn,)
            )
            self.writer.execute(
                "UPDATE incidents SET withdrawn = true, final = true, stored_at = now() "
                "WHERE incident_id = ANY(%s)",
                (withdrawn,),
            )
            for w in update.incidents:
                i = w.correlated.incident
                self.writer.execute(_UPSERT_INCIDENT, _incident_row(w))
                with self.writer.cursor() as cur:
                    cur.executemany(
                        _INSERT_LINK,
                        [(i.incident_id, i.correlator_version, a) for a in i.alarm_ids],
                    )
            self.writer.execute(  # those not in `incidents` too
                "UPDATE incidents SET final = true WHERE incident_id = ANY(%s)",
                (list(update.final),),
            )
        return True

    def heartbeat(self, beat: Heartbeat) -> None:
        self.writer.execute(_INSERT_HEARTBEAT, astuple(beat))


def _incident_row(w: Labeled) -> tuple[Any, ...]:
    """`_INCIDENT_COLUMNS` of an incident, its ranking and labels."""
    i, r = w.correlated.incident, w.correlated.ranking
    return (
        i.incident_id,
        i.replay_run_id,
        i.opened_at,
        i.updated_at,
        i.settled,
        list(i.affected_cells),
        r.root.node_id,
        r.root.level,
        Jsonb([x.as_json() for x in r.candidates]),
        list(r.violations),
        i.detector_model_version,
        i.correlator_version,
        w.reported_description,
        False,  # final: set once the alarms are linked (`PgStore.write`)
        w.correlated.continues,
        *(UNLABELED if w.label is None else w.label.row()),
    )


def main(argv: list[str] | None = None) -> int:
    del argv  # no options: settings are correlation.yaml and service.yaml
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(name)s %(message)s")
    from confluent_kafka import Consumer as KafkaConsumer
    from mlflow import MlflowClient

    from models import tracking

    try:
        reader_settings = DbSettings.from_env(Role.READONLY)
        writer_settings = DbSettings.from_env(Role.PIPELINE_WRITER)
    except DbConfigError as exc:
        log.error("%s", exc)
        return 1
    stop = process.stop_on_signals(log)

    def spec_of(detector: str) -> features.Spec:
        return tracking.detector_spec(MlflowClient(), detector, cache=Path(MODEL_CACHE))

    extra: dict[str, str | int | bool] = {"client.id": GROUP_ID, "auto.offset.reset": "earliest"}
    consumer = KafkaConsumer(kafka.consumer_config(kafka.bootstrap_servers(), GROUP_ID, **extra))
    consumer.subscribe([alarms.TOPIC])
    with reader_settings.connect() as reader, writer_settings.connect() as writer:
        reader.autocommit = writer.autocommit = True  # every read sees the latest rows
        correlator = Correlator(
            PgStore(reader, writer),
            index_from_db(reader),
            spec_of,
            settings=load_settings(),
            labeler=_champion_labeler(MlflowClient()),
        )
        log.info("correlating with %s; %d alarms pending", correlator.version, correlator.rebuild())
        beats = serve(consumer, correlator, load_service_config(), stop=stop)
    log.info("stopped after %d heartbeats", beats)
    return 0


def _champion_labeler(client: Any) -> Labeler | None:
    """The classifier `classifier@champion` points to now, pinned; None (logged) if none."""
    from models import tracking

    current = tracking.champion(client, tracking.CLASSIFIER)
    if current is None:
        model = f"{tracking.CLASSIFIER}@{tracking.ALIAS}"
        log.warning("no %s: incidents are written unlabeled", model)
        return None
    labeler = load_labeler(client, str(current.version), cache=Path(MODEL_CACHE))
    log.info("labeling with %s", labeler.version)
    return labeler


if __name__ == "__main__":
    sys.exit(main())
