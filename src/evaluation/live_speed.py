"""The correlator at live speed: one 10-minute interval per 10 minutes (milestone 16, rank 3).

    python -m evaluation.live_speed [--schedules 8] [--workers 4] [--data-dir data]
    make live-speed

Every other measurement replays days as fast as it can. Here the service's own `Correlator` runs
in memory on a fake clock: an interval's telemetry and alarms arrive when the interval ends, the
detector beats, and the correlator is asked what to store then and once more after its quiet
time. Nothing is stored.

**The harness must be right first:** the same store and class, given every alarm at once as a
fast replay does, has to give exactly the offline incidents (`correlation.pipeline`), else
ValueError and no result.

Reported for the live run: the incidents stored at the end and how many differ from the offline
ones (missing, extra, or with other alarms, root candidates, violations or report text); how many
incidents shown were withdrawn; and what an engineer saw **first**: a fault's delay runs from its
onset to the first incident shown that matches it, in intervals (0 is the interval of the onset,
as for alarms). **Single** faults share no offline incident with another impact fault.

**A simulated operator** (milestone 17; in memory, never the database) then approves incidents
after each wait of `OPERATORS`, one per offline incident: a frozen incident's
later alarms open another, and this counts how often, and how many of those name it
(`Correlated.continues`; wrong if the two share no offline incident). Validation
days (Rule 7), SYNTHETIC faults: the stored tuning schedule and development seeds, never judgment
ones.
"""

from __future__ import annotations

import argparse
import logging
import sys
from collections import defaultdict
from collections.abc import Callable, Iterable, Mapping, Sequence
from contextlib import nullcontext
from dataclasses import astuple, dataclass, field, replace
from datetime import datetime, timedelta
from pathlib import Path
from typing import Protocol

import mlflow
import numpy as np
import polars as pl

from classification.label import Labeled, Labeler, label
from common import splits
from common.alarms import AlarmMessage
from common.changes import ChangeEvent
from common.power import PowerEvent
from common.reports import FieldReport
from common.telemetry import INTERVAL
from correlation.config import Settings, correlator_version, load_settings
from correlation.pipeline import Correlated, correlate
from correlation.rank import EvidenceWindow
from correlation.service import (
    Correlator,
    Heartbeat,
    Resumed,
    Update,
    load_service_config,
)
from evaluation import (
    correlation_report,
    ground_truth,
    labels,
    many_schedules,
    metrics,
    report,
    validation_report,
)
from evaluation.correlate_check import untouched
from evaluation.ground_truth import Fault
from evaluation.mesh_bars import IMPACTS, MAX_DELAY, SEVERAL
from models import cli, tracking, tune
from producer import data_prep, injector, replay
from producer.topology import Index
from streaming import features

log = logging.getLogger("evaluation.live_speed")

OFFLINE, LIVE = "offline (fast replay)", "live"
# How long an incident is shown before the simulated operator approves it (minutes), and whether
# only every second one is: then the others show what an approval does to its neighbours.
OPERATORS = ((0, False), (30, False), (60, False), (120, False), (60, True))


@dataclass
class MemoryStore:
    """`correlation.service.Store` with the telemetry that has arrived by data time `at`. Change
    events, power events and field reports are all there from the start, as the replay writes
    them: it is for the service not to use one dated later."""

    rows: pl.DataFrame  # the run's telemetry
    change_events: Sequence[ChangeEvent]
    power_events: Sequence[PowerEvent]
    field_reports: Sequence[FieldReport]
    at: datetime  # the latest interval that has ended
    busy_at: datetime | None = None
    alarms: list[AlarmMessage] = field(default_factory=list)
    incidents: dict[str, Labeled] = field(default_factory=dict)  # as stored now
    withdrawn: set[str] = field(default_factory=set)
    approved: dict[str, Labeled] = field(default_factory=dict)  # as the operator approved them

    def open_runs(self, version: str) -> list[str]:
        return sorted({a.replay_run_id for a in self.alarms})

    def resume(self, run: str, version: str) -> Resumed:
        return Resumed(list(self.alarms), set(), [], {})

    def decided(self, incident_ids: Iterable[str]) -> set[str]:
        return self.approved.keys() & set(incident_ids)

    def stored_ids(self, alarm_ids: Iterable[str]) -> set[str]:
        return set(alarm_ids)

    def evidence_rows(self, run: str, window: EvidenceWindow) -> pl.DataFrame:
        end = min(window.end, self.at)
        return self.rows.filter(
            pl.col("interval_start").is_between(window.start, end)
            & pl.col("cell_id").is_in(list(window.cells))
        )

    def changes(self, run: str) -> tuple[ChangeEvent, ...]:
        return tuple(self.change_events)

    def power(self, run: str) -> tuple[PowerEvent, ...]:
        return tuple(self.power_events)

    def reports(self, run: str) -> tuple[FieldReport, ...]:
        return tuple(self.field_reports)

    def last_interval(self, run: str) -> datetime | None:
        return self.at

    def detector_busy_at(self) -> datetime | None:
        return self.busy_at

    def write(self, update: Update) -> bool:
        for i in update.withdrawn:
            del self.incidents[i]
            self.withdrawn.add(i)
        for w in update.incidents:
            self.incidents[w.correlated.incident.incident_id] = w
        return True

    def heartbeat(self, beat: Heartbeat) -> None: ...


class Watcher(Protocol):
    """Looks at what the store shows at the end of each interval."""

    def act(self, store: MemoryStore) -> None: ...


@dataclass
class Operator:
    """Approves an incident once it has been shown for `wait`; at most one per offline incident
    (`origin`: alarm ID -> offline incident), so what an approval left behind is not approved."""

    wait: timedelta
    origin: Mapping[str, str]
    half: bool = False  # only the offline incidents whose ID ends in an even digit
    since: dict[str, datetime] = field(default_factory=dict)  # incident -> first shown
    done: set[str] = field(default_factory=set)  # offline incidents acted on

    def act(self, store: MemoryStore) -> None:
        for i, w in store.incidents.items():
            shown_for = store.at - self.since.setdefault(i, store.at)
            if i in store.approved or shown_for < self.wait:
                continue
            whole = {self.origin[a] for a in w.correlated.incident.alarm_ids}
            if self.half and any(int(o[-1], 16) % 2 for o in whole):
                continue
            if self.done.isdisjoint(whole):
                store.approved[i] = w
                self.done |= whole


@dataclass(frozen=True)
class Written:
    correlated: Correlated
    delay_from: datetime  # wall clock when written, minus the interval that had to end first


Make = Callable[[MemoryStore, Callable[[], datetime]], Correlator]


def correlators(
    spec: features.Spec, index: Index, settings: Settings, labeler: Labeler | None = None
) -> Make:
    """The service's own class over a store, for a detector packaged with `spec`."""
    return lambda store, clock: Correlator(
        store, index, lambda _version: spec, settings=settings, labeler=labeler, clock=clock
    )


def first_interval(rows: pl.DataFrame) -> datetime:
    """Where a live run over the telemetry `rows` starts. ValueError without any."""
    start = rows["interval_start"].min()
    if not isinstance(start, datetime):
        raise ValueError("no telemetry")
    return start


def fast(messages: Sequence[AlarmMessage], store: MemoryStore, make: Make) -> list[Labeled]:
    """Every alarm at once, then quiet: a fast replay."""
    now = [store.at + INTERVAL]
    service = make(store, lambda: now[0])
    store.alarms, store.busy_at = list(messages), now[0]
    service.add(messages)
    cfg = load_service_config()
    now[0] += timedelta(seconds=cfg.idle_flush_seconds)
    return service.due(cfg)


@dataclass(frozen=True)
class Lived:
    """A live run: every version of an incident shown, those stored at the end, those withdrawn."""

    shown: list[Written]  # in time order
    final: list[Labeled]
    withdrawn: set[str]
    approved: dict[str, Labeled]


def live(
    messages: Sequence[AlarmMessage],
    store: MemoryStore,
    make: Make,
    *,
    start: datetime,
    end: datetime,
    watcher: Watcher | None = None,
) -> Lived:
    """One interval at a time from `start` to `end`; `watcher` looks at the end of each."""
    arriving: dict[datetime, list[AlarmMessage]] = defaultdict(list)
    for m in messages:
        arriving[m.interval_start].append(m)
    cfg = load_service_config()
    now = [start]
    service = make(store, lambda: now[0])
    shown: list[Written] = []
    store.at = start
    while store.at <= end:
        now[0] = store.busy_at = store.at + INTERVAL
        new = arriving.get(store.at, [])
        store.alarms.extend(new)
        service.add(new)
        for quiet in (0.0, cfg.idle_flush_seconds):
            now[0] += timedelta(seconds=quiet)
            shown += [Written(w.correlated, now[0] - INTERVAL) for w in service.due(cfg)]
        if watcher is not None:
            watcher.act(store)
        store.at += INTERVAL
    return Lived(shown, list(store.incidents.values()), store.withdrawn, store.approved)


@dataclass(frozen=True)
class Tally:
    """One path on one schedule. Counts add up over schedules; `delays` join."""

    incidents: int = 0
    false: int = 0
    single: int = 0  # single faults with an incident
    several: int = 0  # of those, with 2 or more
    root_first: int = 0  # of those, the first incident ranks the root #1
    delays: tuple[float, ...] = ()  # detected impact faults, onset to first incident
    shown: int = 0  # incidents ever shown
    withdrawn: int = 0  # of those, gone later
    differ: int = 0  # incidents not exactly as offline

    def __add__(self, other: Tally) -> Tally:
        return Tally(*(a + b for a, b in zip(astuple(self), astuple(other), strict=True)))


def tally(found: Sequence[Correlated], faults: Sequence[Fault], single: set[str]) -> Tally:
    """The counts of `found`; a fault's first incident is its earliest."""
    by_fault: dict[str, list[Correlated]] = defaultdict(list)
    false = 0
    for c in found:
        matched = metrics.matched_faults(c.incident, faults)
        false += not matched
        for f in matched:
            if f.impact in IMPACTS:
                by_fault[f.fault_id].append(c)
    known = {f.fault_id: f for f in faults}
    alone = single & by_fault.keys()
    first = {i: min(by_fault[i], key=lambda c: c.incident.opened_at) for i in alone}
    return Tally(
        incidents=len(found),
        false=false,
        single=len(alone),
        several=sum(len(by_fault[i]) >= SEVERAL for i in alone),
        root_first=sum(known[i].rank_in(c.ranking.candidates) == 1 for i, c in first.items()),
    )


def tally_live(
    lived: Lived, offline: Sequence[Labeled], faults: Sequence[Fault], single: set[str]
) -> Tally:
    """The final incidents, with the delay and the root of the first version shown that matches
    each fault (it may join an incident already open)."""
    final = tally([w.correlated for w in lived.final], faults, single)
    first: dict[str, tuple[Fault, Written]] = {}
    for w in lived.shown:
        for f in metrics.matched_faults(w.correlated.incident, faults):
            if f.impact in IMPACTS:
                first.setdefault(f.fault_id, (f, w))
    ours, theirs = by_id(lived.final), by_id(offline)
    return replace(
        final,
        root_first=sum(
            f.rank_in(w.correlated.ranking.candidates) == 1
            for i, (f, w) in first.items()
            if i in single
        ),
        # as `metrics.outcome`: an alarm just before the onset is no delay
        delays=tuple(max(0.0, (w.delay_from - f.onset) / INTERVAL) for f, w in first.values()),
        shown=len({w.correlated.incident.incident_id for w in lived.shown}),
        withdrawn=len(lived.withdrawn),
        differ=sum(ours.get(i) != theirs.get(i) for i in ours.keys() | theirs.keys()),
    )


@dataclass(frozen=True)
class Approvals:
    """What approving after one wait did. Counts add up over schedules; `alarms` join."""

    alarms: tuple[int, ...] = ()  # of each approved incident, when approved
    changed: int = 0  # approved incidents not as approved at the end
    split: int = 0  # approved incidents with a further one from the same offline incident
    further: int = 0  # those further incidents
    same_root: int = 0  # of those, with the approved one's root
    several: int = 0  # single faults with 2 or more incidents
    compared: int = 0  # offline incidents that share no alarm with an approved one
    differ: int = 0  # of those, not stored exactly so
    left: int = 0  # incidents that are some approved one's further incident
    linked: int = 0  # of those, naming that one
    links: int = 0  # incidents that name an approved one, rightly or not

    def __add__(self, other: Approvals) -> Approvals:
        return Approvals(*(a + b for a, b in zip(astuple(self), astuple(other), strict=True)))


def _alarm_ids(found: Mapping[str, Labeled]) -> dict[str, tuple[str, ...]]:
    return {i: w.correlated.incident.alarm_ids for i, w in found.items()}


def origins(offline: Mapping[str, Labeled]) -> dict[str, str]:
    """Alarm ID -> the offline incident that holds it."""
    return {a: i for i, alarm_ids in _alarm_ids(offline).items() for a in alarm_ids}


def approvals(
    lived: Lived, offline: Sequence[Labeled], faults: Sequence[Fault], single: set[str]
) -> Approvals:
    """What `lived`, run with an `Operator`, shows at the end."""
    ours, theirs = by_id(lived.final), by_id(offline)
    origin = origins(theirs)
    from_: dict[str, set[str]] = defaultdict(set)  # offline incident -> final ones
    for i, alarm_ids in _alarm_ids(ours).items():
        for a in alarm_ids:
            from_[origin[a]].add(i)
    further = {
        i: set[str]().union(*(from_[origin[a]] for a in w.correlated.incident.alarm_ids)) - {i}
        for i, w in lived.approved.items()
    }
    roots = {i: w.correlated.ranking.candidates[0].node_id for i, w in ours.items()}
    left = untouched(_alarm_ids(ours), _alarm_ids(theirs), lived.approved)
    alone = left.offline | left.neighbors
    named = {i: c for i, w in ours.items() if (c := w.correlated.continues) is not None}
    return Approvals(
        alarms=tuple(len(w.correlated.incident.alarm_ids) for w in lived.approved.values()),
        changed=sum(ours.get(i) != w for i, w in lived.approved.items()),
        split=sum(bool(x) for x in further.values()),
        further=sum(len(x) for x in further.values()),
        same_root=sum(roots[j] == roots[i] for i, x in further.items() for j in x),
        several=tally([w.correlated for w in lived.final], faults, single).several,
        compared=len(alone),
        differ=sum(ours.get(i) != theirs[i] for i in alone),
        left=len(set[str]().union(*further.values())),
        linked=sum(i in further.get(c, ()) for i, c in named.items()),
        links=len(named),
    )


def single_faults(offline: Sequence[Correlated], faults: Sequence[Fault]) -> set[str]:
    """The impact faults whose every offline incident matches no other impact fault."""
    seen: set[str] = set()
    shared: set[str] = set()
    for c in offline:
        ids = {
            f.fault_id for f in metrics.matched_faults(c.incident, faults) if f.impact in IMPACTS
        }
        seen |= ids
        shared |= ids if len(ids) >= SEVERAL else set()
    return seen - shared


@dataclass(frozen=True)
class Scored:
    """One schedule."""

    fingerprint: str
    alarm_delays: tuple[float, ...]
    paths: dict[str, Tally]
    approved: dict[tuple[int, bool], Approvals]  # by `OPERATORS`


def score(data_dir: Path, seed: int | None) -> Scored:
    """Development `seed` (None: the stored tuning schedule). ValueError if a fast
    replay does not equal the offline run."""
    split = splits.Split.VALIDATION
    days = list(data_prep.require_processed_days(data_dir, split))
    with (
        validation_report.loaded_champion() as champion,
        nullcontext() if seed is None else injector.validation_seed(seed),
    ):
        truth = ground_truth.built(data_dir, split)
        scoring, frame = labels.scoring_of(champion, data_dir, days)
        gaps = report.gaps(frame)
        del frame  # the days' features: not held beside the evidence
        messages, context = labels.alarms_in_context(data_dir, split, days, scoring, truth)
        rows = replay.telemetry_for(data_dir, days, inject=True).rows
    inputs, end = context.inputs, correlation_report.last_interval(days)

    def store() -> MemoryStore:
        return MemoryStore(rows, inputs.changes, inputs.power, context.field_reports, end)

    make = correlators(champion.package.spec, inputs.index, inputs.settings)
    found = correlate(messages, inputs, until=end)
    offline = label([(c, inputs) for c in found], context.field_reports, None)
    if by_id(fast(messages, store(), make)) != by_id(offline):
        raise ValueError(f"{truth.fingerprint[:8]}: a fast replay does not equal the offline run")
    single = single_faults(found, truth.faults)
    start = first_interval(rows)
    lived = live(messages, store(), make, start=start, end=end)
    summary = metrics.evaluate(
        scoring.alarms, truth.faults, days=days, index=inputs.index, gaps=gaps
    )
    impact = {f.fault_id: f.impact for f in truth.faults}
    alarms = tuple(
        float(o.time) for o in summary.outcomes if o.detected and impact[o.fault_id] in IMPACTS
    )
    paths = {
        OFFLINE: tally(found, truth.faults, single),
        LIVE: tally_live(lived, offline, truth.faults, single),
    }
    approved = {}
    for minutes, half in OPERATORS:
        operator = Operator(timedelta(minutes=minutes), origins(by_id(offline)), half)
        acted = live(messages, store(), make, start=start, end=end, watcher=operator)
        approved[minutes, half] = approvals(acted, offline, truth.faults, single)
    return Scored(truth.fingerprint, alarms, paths, approved)


def by_id(found: Iterable[Labeled]) -> dict[str, Labeled]:
    return {w.correlated.incident.incident_id: w for w in found}


def _delay(delays: Sequence[float]) -> str:
    if not delays:
        return "n/a"
    return f"{np.median(delays):.1f} ({sum(d <= MAX_DELAY for d in delays)}/{len(delays)})"


def render(
    names: Sequence[str], delays: Sequence[float], paths: dict[str, Tally], days: int
) -> str:
    settings = load_settings()
    lines = [
        "# The correlator at live speed",
        "",
        f"{len(names)} SYNTHETIC validation schedules ({days} days): {', '.join(names)}. "
        f"{correlator_version(settings)}. A fast replay in the same harness gave exactly the "
        f"offline incidents on every schedule. Code {tracking.code_version()}.",
        "",
        "| Path | Incidents | False per day | Single faults with 2+ incidents "
        "| First incident ranks the root #1 | Median delay to an incident, intervals (<= 2) "
        "| Not as offline | Withdrawn |",
        "|---|---:|---:|---:|---:|---|---:|---:|",
        f"| *first alarm* | | | | | {_delay(delays)} | | |",
    ]
    for name, t in paths.items():
        lines.append(
            f"| {name} | {t.incidents} | {t.false / days:.2f} | {_share(t.several, t.single)} "
            f"| {_share(t.root_first, t.single)} | {_delay(t.delays)} | {t.differ} "
            f"| {_share(t.withdrawn, t.shown)} |"
        )
    return "\n".join([*lines, ""])


def render_approvals(approved: Mapping[tuple[int, bool], Approvals], offline: Tally) -> str:
    lines = [
        "## A simulated operator approves each incident",
        "",
        f"One approval per offline incident. Offline, {offline.several}/{offline.single} single "
        "faults have 2 or more incidents.",
        "",
        "| Shown for, minutes | Approved | Alarms at approval, median [quartiles] | Changed after "
        "| Got a further incident | Further incidents with the same root "
        "| Single faults with 2+ incidents | Not approved, and not as offline "
        "| Further incidents that name it | Wrong links |",
        "|---:|---:|---|---:|---:|---:|---:|---:|---:|---:|",
    ]
    for (minutes, half), a in approved.items():
        low, mid, high = np.percentile(a.alarms, (25, 50, 75)) if a.alarms else (0, 0, 0)
        lines.append(
            f"| {minutes}{' (half of them)' if half else ''} | {len(a.alarms)} "
            f"| {mid:.0f} [{low:.0f}, {high:.0f}] | {a.changed} "
            f"| {_share(a.split, len(a.alarms))} | {_share(a.same_root, a.further)} "
            f"| {_share(a.several, offline.single)} | {_share(a.differ, a.compared)} "
            f"| {_share(a.linked, a.left)} | {_share(a.links - a.linked, a.links)} |"
        )
    return "\n".join([*lines, ""])


def _share(n: int, of: int) -> str:
    return f"{n}/{of} ({n / of:.1%})" if of else "n/a"


def run(data_dir: Path, seeds: Sequence[int | None], workers: int) -> str:
    """Measure `seeds` (as `score`), log one MLflow run; returns the report. Raises as `score`."""
    with many_schedules.pool(workers) as pool:
        scored = list(pool.map(score, [data_dir] * len(seeds), seeds))
    paths = {name: sum((x.paths[name] for x in scored), Tally()) for name in (OFFLINE, LIVE)}
    approved = {m: sum((x.approved[m] for x in scored), Approvals()) for m in OPERATORS}
    names = [
        x.fingerprint[:8] if seed is None else f"{seed}"
        for seed, x in zip(seeds, scored, strict=True)
    ]
    days = len(splits.days(splits.Split.VALIDATION)) * len(seeds)
    md = render(names, [d for x in scored for d in x.alarm_delays], paths, days)
    md += "\n" + render_approvals(approved, paths[OFFLINE])
    with tracking.start_run(tune.EXPERIMENT, run_name="live-speed"):
        snapshot = data_prep.snapshot(data_dir, splits.days(splits.Split.VALIDATION))
        mlflow.set_tags({**tracking.validation_tags(snapshot), "role": "live-speed"})
        mlflow.log_param("schedules", ",".join(names))
        mlflow.log_text(md, "report.md")
    return md


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawTextHelpFormatter)
    ap.add_argument("--schedules", type=int, default=8, help="development seeds beside the stored")
    ap.add_argument(
        "--skip", type=int, default=0, help="leave out the stored one and the first N seeds"
    )
    ap.add_argument("--workers", type=int, default=4)
    ap.add_argument("--data-dir", type=Path, default=Path("data"))
    args = ap.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
    fresh = many_schedules.DEVELOPMENT[args.skip :][: args.schedules]
    try:
        sys.stdout.write(run(args.data_dir, fresh if args.skip else [None, *fresh], args.workers))
    except cli.RUN_ERRORS as exc:
        log.error("%s", exc)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
