"""Streaming correlator: Kafka `alarms` -> incidents in Postgres (milestone 3, step 7).

    python -m correlation.service        # in the detector image: make correlate

Per replay run it keeps the *pending* alarms, those not yet in a written incident, and writes
an incident only once it is final, so a written incident is never regrouped and its ID never
changes (`DECISIONS.md` 2026-11-29, M3 Step 7, the user's choice):
- **watermark:** an incident settled at the run's latest alarm interval minus
  `lateness_intervals` (`service.yaml`) is written; alarms arrive out of order, and an incident
  written earlier could still gain an earlier first alarm (a new ID);
- **finish:** once the run's alarms and the detector have both been quiet for
  `idle_flush_seconds`, the run is finished: every incident is written at its last telemetry
  interval, settled or not. An alarm for it arriving later starts a new incident;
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
Grouping and ranking are `correlation.group` / `correlation.rank`, as offline
(`correlation.pipeline`); evidence is read from Postgres `telemetry_raw` / `change_events` as
`readonly`, against the fitted reference packaged with each incident's detector version.
Incidents and `incident_alarms` are upserted as `pipeline_writer` (deterministic IDs), with one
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
from common.reports import FieldReport
from common.telemetry import INTERVAL
from correlation import evidence
from correlation.config import Settings, correlator_version, load_settings
from correlation.group import Incident, group
from correlation.pipeline import Correlated
from correlation.rank import EvidenceWindow, Inputs, Ranking, evidence_window, rank
from producer.topology import LINK_COLUMNS, Index, Link, Node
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


class Store(Protocol):
    """Postgres as the correlator sees it (`PgStore`; fakes in unit tests)."""

    def open_runs(self, version: str) -> list[str]:
        """Runs with stored alarms not yet in an incident of `version`."""
        ...

    def unwritten(self, run: str, version: str) -> tuple[list[AlarmMessage], set[str]]:
        """The run's stored alarms not yet in an incident of `version`, and the IDs that are."""
        ...

    def stored_ids(self, alarm_ids: Iterable[str]) -> set[str]:
        """The IDs among `alarm_ids` that Postgres `alarms` holds."""
        ...

    def evidence_rows(self, run: str, window: EvidenceWindow) -> pl.DataFrame:
        """`telemetry_raw` rows (`telemetry.ROW_SCHEMA`) of the window's cells and times."""
        ...

    def changes(self, run: str) -> tuple[ChangeEvent, ...]: ...
    def reports(self, run: str) -> tuple[FieldReport, ...]: ...

    def last_interval(self, run: str) -> datetime | None:
        """The run's latest telemetry interval stored."""
        ...

    def detector_busy_at(self) -> datetime | None:
        """When the detector last scored rows (its latest heartbeat with rows)."""
        ...

    def write(self, written: Sequence[Labeled]) -> None: ...
    def heartbeat(self, beat: Heartbeat) -> None: ...


@dataclass
class RunState:
    latest: datetime  # the latest alarm interval seen
    last_alarm_at: datetime  # wall clock of the last new alarm
    pending: dict[str, AlarmMessage] = field(default_factory=dict)
    written: set[str] = field(default_factory=set)  # alarm IDs already in written incidents
    waiting_since: datetime | None = None  # an incident has waited for evidence since then

    def put(self, a: AlarmMessage) -> None:
        self.pending[a.alarm_id] = a
        self.latest = max(self.latest, a.interval_start)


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
        """Load every run with stored alarms not yet in an incident (at start); returns how
        many alarms are pending."""
        for run in self.store.open_runs(self.version):
            self._load(run, None)
        return self.pending()

    def add(self, messages: Iterable[AlarmMessage]) -> int:
        """Take new alarms (repeats and already-written ones are dropped); returns how many."""
        added = 0
        for m in messages:
            state = self.runs.get(m.replay_run_id) or self._load(m.replay_run_id, m.interval_start)
            if m.alarm_id in state.written or m.alarm_id in state.pending:
                continue
            state.put(m)
            state.last_alarm_at = self.clock()
            added += 1
        return added

    def _load(self, run: str, first: datetime | None) -> RunState:
        """A run's state from Postgres: its alarms not yet in an incident are pending."""
        stored, written = self.store.unwritten(run, self.version)
        latest = max((a.interval_start for a in stored), default=first)
        if latest is None:  # an open run always has a stored alarm
            raise RuntimeError(f"run {run}: no alarm to start from")
        state = self.runs[run] = RunState(latest, self.clock(), written=written)
        for a in stored:
            state.put(a)
        return state

    def due(self, cfg: ServiceConfig) -> list[Labeled]:
        """Rank, label and return what is final now: incidents settled at each run's watermark, and
        every incident of runs quiet (with the detector) for `idle_flush_seconds`, at their last
        telemetry interval. Written incidents' alarms leave the pending set."""
        now, idle = self.clock(), timedelta(seconds=cfg.idle_flush_seconds)
        busy = self.store.detector_busy_at()
        detector_idle = busy is None or now - busy >= idle
        out: list[Labeled] = []
        for run, state in self.runs.items():
            if not state.pending:
                continue
            if detector_idle and now - state.last_alarm_at >= idle:  # the run is finished
                until = max(self.store.last_interval(run) or state.latest, state.latest)
                out += self._final(run, state, until=until, finish=True, cfg=cfg)
            else:
                watermark = state.latest - cfg.lateness_intervals * INTERVAL
                out += self._final(run, state, until=watermark, finish=False, cfg=cfg)
        return out

    def _final(
        self, run: str, state: RunState, *, until: datetime, finish: bool, cfg: ServiceConfig
    ) -> list[Labeled]:
        """The incidents final at `until` (finishing the run: all of them), ranked and labeled.
        One whose span lacks telemetry rows waits, up to `evidence_wait_seconds`."""
        known = [a for a in state.pending.values() if a.interval_start <= until]
        grouped = group(known, self.index, settings=self.settings, until=until) if known else []
        incidents = [inc for inc in grouped if inc.settled or finish]
        if not incidents:
            return []
        windows = [evidence_window(inc, self.index) for inc in incidents]
        frames = [self.store.evidence_rows(run, w) for w in windows]
        gaps = [_missing(f, w) for f, w in zip(frames, windows, strict=True)]
        now = self.clock()
        if any(gaps):
            state.waiting_since = state.waiting_since or now
        waited = state.waiting_since is not None and now - state.waiting_since >= timedelta(
            seconds=cfg.evidence_wait_seconds
        )
        changes = self.store.changes(run)
        ranked: list[tuple[Correlated, Inputs]] = []
        for inc, frame, gap in zip(incidents, frames, gaps, strict=True):
            if gap and not waited:
                continue  # its evidence may still come
            spec = self._spec_of(inc.detector_model_version)
            ev = evidence.frame(frame, spec.reference, spec.config)
            inputs = Inputs(self.index, ev, changes, self.settings)
            ranked.append((Correlated(inc, self._rank(inc, state, inputs, gap)), inputs))
        # Labeled before the state changes: a failed report read or prediction leaves the
        # alarms pending, as Postgres has them.
        labeled = label(ranked, self.store.reports(run), self.labeler) if ranked else []
        for w in labeled:
            for a in w.correlated.incident.alarm_ids:  # written: never regrouped
                del state.pending[a]
                state.written.add(a)
        if not any(gaps) or waited:
            state.waiting_since = None
        return labeled

    def _rank(self, inc: Incident, state: RunState, inputs: Inputs, gap: int) -> Ranking:
        members = [state.pending[a] for a in inc.alarm_ids]
        ranking = rank(inc, members, inputs)
        if not gap:
            return ranking
        note = f"evidence incomplete: {gap} telemetry rows of the incident's span missing"
        return dataclasses.replace(ranking, violations=(*ranking.violations, note))

    def pending(self) -> int:
        return sum(len(s.pending) for s in self.runs.values())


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
            if written:
                correlator.store.write(written)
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
    "detector_model_version", "correlator_version", "reported_description", *Label.STORED,
)  # fmt: skip
_UPSERT_INCIDENT = insert_into("incidents", _INCIDENT_COLUMNS) + sql.SQL(
    " ON CONFLICT (incident_id) DO NOTHING"  # deterministic and written once: a re-run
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


class PgStore:
    """`Store` on Postgres: reads as `readonly`, writes as `pipeline_writer`; fixed queries,
    parameters only."""

    def __init__(self, reader: Any, writer: Any) -> None:
        self.reader, self.writer = reader, writer

    def open_runs(self, version: str) -> list[str]:
        rows = self.reader.execute(
            "SELECT DISTINCT a.replay_run_id FROM alarms a WHERE NOT EXISTS ("
            "SELECT 1 FROM incident_alarms ia WHERE ia.alarm_id = a.alarm_id "
            "AND ia.correlator_version = %s) ORDER BY 1",
            (version,),
        )
        return [r[0] for r in rows]

    def alarms(self, run: str) -> list[AlarmMessage]:
        """Every stored alarm of `run`."""
        rows = self.reader.execute(_SELECT_ALARMS, (run,)).fetchall()
        return [AlarmMessage(**dict(zip(_ALARM_COLUMNS, r, strict=True))) for r in rows]

    def unwritten(self, run: str, version: str) -> tuple[list[AlarmMessage], set[str]]:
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

    def write(self, written: Sequence[Labeled]) -> None:
        with self.writer.transaction():
            for w in written:
                i = w.correlated.incident
                self.writer.execute(_UPSERT_INCIDENT, _incident_row(w))
                for alarm_id in i.alarm_ids:
                    self.writer.execute(
                        _INSERT_LINK, (i.incident_id, i.correlator_version, alarm_id)
                    )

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
        *(UNLABELED if w.label is None else w.label.row()),
    )


def _select(reader: Any, table: str, columns: Sequence[str]) -> list[dict[str, Any]]:
    rows = reader.execute(
        sql.SQL("SELECT {} FROM {}").format(
            sql.SQL(", ").join(map(sql.Identifier, columns)), sql.Identifier(table)
        )
    ).fetchall()
    return [dict(zip(columns, r, strict=True)) for r in rows]


def load_index(reader: Any) -> Index:
    """The SYNTHETIC topology from Postgres `topology_nodes` and `topology_links`
    (`make db-topology`). Refuses (RuntimeError) an empty table of either: without links the
    correlator would group and rank on the tree and drift from the offline correlator."""
    nodes = _select(reader, "topology_nodes", [f.name for f in fields(Node)])
    links = _select(reader, "topology_links", LINK_COLUMNS)
    for table, rows in (("topology_nodes", nodes), ("topology_links", links)):
        if not rows:
            raise RuntimeError(f"{table} is empty: run `make db-topology`")
    return Index((Node(**r) for r in nodes), (Link(**r) for r in links))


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
            load_index(reader),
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
