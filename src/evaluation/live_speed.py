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
ones (missing, extra, or with other alarms, root candidates or violations); how many incidents
shown were withdrawn; and what an engineer saw **first**: a fault's delay runs from its onset to
the first incident shown that matches it, in intervals (0 is the interval of the onset, as for
alarms). **Single** faults share no offline incident with another impact fault. Validation days
(Rule 7), SYNTHETIC faults: the stored tuning schedule and development seeds, never judgment ones.
"""

from __future__ import annotations

import argparse
import logging
import multiprocessing
import os
import sys
from collections import defaultdict
from collections.abc import Callable, Iterable, Sequence
from concurrent.futures import ProcessPoolExecutor
from contextlib import nullcontext
from dataclasses import astuple, dataclass, field, replace
from datetime import datetime, timedelta
from pathlib import Path

import mlflow
import numpy as np
import polars as pl

from common import splits
from common.alarms import AlarmMessage
from common.changes import ChangeEvent
from common.power import PowerEvent
from common.reports import FieldReport
from common.telemetry import INTERVAL
from correlation.config import correlator_version, load_settings
from correlation.pipeline import Correlated, correlate
from correlation.rank import EvidenceWindow
from correlation.service import (
    Correlator,
    Heartbeat,
    Resumed,
    Update,
    load_service_config,
)
from evaluation import correlation_report, ground_truth, labels, metrics, validation_report
from evaluation.ground_truth import Fault
from evaluation.many_schedules import DEVELOPMENT
from evaluation.mesh_bars import IMPACTS, SEVERAL
from models import cli, tracking, tune
from producer import data_prep, injector, replay

log = logging.getLogger("evaluation.live_speed")

OFFLINE, LIVE = "offline (fast replay)", "live"


@dataclass
class MemoryStore:
    """`correlation.service.Store` holding what has arrived by data time `at`."""

    rows: pl.DataFrame  # the run's telemetry
    change_events: Sequence[ChangeEvent]
    power_events: Sequence[PowerEvent]
    at: datetime  # the latest interval that has ended
    busy_at: datetime | None = None
    alarms: list[AlarmMessage] = field(default_factory=list)
    incidents: dict[str, Correlated] = field(default_factory=dict)  # as stored now
    withdrawn: set[str] = field(default_factory=set)

    def open_runs(self, version: str) -> list[str]:
        return sorted({a.replay_run_id for a in self.alarms})

    def resume(self, run: str, version: str) -> Resumed:
        return Resumed(list(self.alarms), set(), {})

    def decided(self, incident_ids: Iterable[str]) -> set[str]:
        return set()  # no operator in the harness (tests/correlation/test_service.py has one)

    def stored_ids(self, alarm_ids: Iterable[str]) -> set[str]:
        return set(alarm_ids)

    def evidence_rows(self, run: str, window: EvidenceWindow) -> pl.DataFrame:
        end = min(window.end, self.at)
        return self.rows.filter(
            pl.col("interval_start").is_between(window.start, end)
            & pl.col("cell_id").is_in(list(window.cells))
        )

    def changes(self, run: str) -> tuple[ChangeEvent, ...]:
        return tuple(c for c in self.change_events if c.applied_at < self.at + INTERVAL)

    def power(self, run: str) -> tuple[PowerEvent, ...]:
        return tuple(p for p in self.power_events if p.sent_at < self.at + INTERVAL)

    def reports(self, run: str) -> tuple[FieldReport, ...]:
        return ()  # read for labels only, and nothing is labeled here

    def last_interval(self, run: str) -> datetime | None:
        return self.at

    def detector_busy_at(self) -> datetime | None:
        return self.busy_at

    def write(self, update: Update) -> bool:
        for i in update.withdrawn:
            del self.incidents[i]
            self.withdrawn.add(i)
        for w in update.incidents:
            self.incidents[w.correlated.incident.incident_id] = w.correlated
        return True

    def heartbeat(self, beat: Heartbeat) -> None: ...


@dataclass(frozen=True)
class Written:
    correlated: Correlated
    delay_from: datetime  # wall clock when written, minus the interval that had to end first


Make = Callable[[MemoryStore, Callable[[], datetime]], Correlator]


def fast(messages: Sequence[AlarmMessage], store: MemoryStore, make: Make) -> list[Correlated]:
    """Every alarm at once, then quiet: a fast replay."""
    now = [store.at + INTERVAL]
    service = make(store, lambda: now[0])
    store.alarms, store.busy_at = list(messages), now[0]
    service.add(messages)
    cfg = load_service_config()
    now[0] += timedelta(seconds=cfg.idle_flush_seconds)
    return [w.correlated for w in service.due(cfg)]


@dataclass(frozen=True)
class Lived:
    """A live run: every version of an incident shown, those stored at the end, those withdrawn."""

    shown: list[Written]  # in time order
    final: list[Correlated]
    withdrawn: set[str]


def live(
    messages: Sequence[AlarmMessage],
    store: MemoryStore,
    make: Make,
    *,
    start: datetime,
    end: datetime,
) -> Lived:
    """One interval at a time from `start` to `end`."""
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
        store.at += INTERVAL
    return Lived(shown, list(store.incidents.values()), store.withdrawn)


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


def tally(written: Sequence[Written], faults: Sequence[Fault], single: set[str]) -> Tally:
    by_fault: dict[str, list[Written]] = defaultdict(list)
    false = 0
    for w in written:
        matched = metrics.matched_faults(w.correlated.incident, faults)
        false += not matched
        for f in matched:
            if f.impact in IMPACTS:
                by_fault[f.fault_id].append(w)
    known = {f.fault_id: f for f in faults}
    first = {i: min(ws, key=lambda w: w.delay_from) for i, ws in by_fault.items()}
    alone = single & by_fault.keys()
    return Tally(
        incidents=len(written),
        false=false,
        single=len(alone),
        several=sum(len(by_fault[i]) >= SEVERAL for i in alone),
        root_first=sum(
            known[i].rank_in(first[i].correlated.ranking.candidates) == 1 for i in alone
        ),
        delays=tuple((w.delay_from - known[i].onset) / INTERVAL for i, w in first.items()),
    )


def tally_live(
    lived: Lived, offline: Sequence[Correlated], faults: Sequence[Fault], single: set[str]
) -> Tally:
    """The final incidents, with the delay and the root of the first version shown that matches
    each fault (it may join an incident already open)."""
    final = tally([Written(c, c.incident.opened_at) for c in lived.final], faults, single)
    first = tally(lived.shown, faults, single)
    ours, theirs = by_id(lived.final), by_id(offline)
    return replace(
        final,
        root_first=first.root_first,
        delays=first.delays,
        shown=len({w.correlated.incident.incident_id for w in lived.shown}),
        withdrawn=len(lived.withdrawn),
        differ=sum(ours.get(i) != theirs.get(i) for i in ours.keys() | theirs.keys()),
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


def alarm_delays(messages: Sequence[AlarmMessage], faults: Sequence[Fault]) -> tuple[float, ...]:
    """Impact faults' delays from onset to the first alarm on their cells."""
    out = []
    for f in faults:
        cells = set(f.cells)
        at = [
            m.interval_start
            for m in messages
            if m.cell_id in cells
            and metrics.matches(m.interval_start, m.interval_start + INTERVAL, (m.cell_id,), f)
        ]
        if at and f.impact in IMPACTS:
            out.append((min(at) - f.onset) / INTERVAL)
    return tuple(out)


def score(data_dir: Path, seed: int | None) -> tuple[str, tuple[float, ...], dict[str, Tally]]:
    """(schedule fingerprint, alarm delays, path -> tally) of development `seed` (None: the
    stored tuning schedule). ValueError if a fast replay does not equal the offline run."""
    split = splits.Split.VALIDATION
    days = list(data_prep.require_processed_days(data_dir, split))
    with (
        validation_report.loaded_champion() as champion,
        nullcontext() if seed is None else injector.validation_seed(seed),
    ):
        truth = ground_truth.built(data_dir, split)
        scoring, _ = labels.scoring_of(champion, data_dir, days)
        messages, context = labels.alarms_in_context(data_dir, split, days, scoring, truth)
        rows = replay.telemetry_for(data_dir, days, inject=True).rows
    inputs, end = context.inputs, correlation_report.last_interval(days)

    def store() -> MemoryStore:
        return MemoryStore(rows, inputs.changes, inputs.power, end)

    def make(s: MemoryStore, clock: Callable[[], datetime]) -> Correlator:
        spec = champion.package.spec
        return Correlator(s, inputs.index, lambda _v: spec, settings=inputs.settings, clock=clock)

    offline = correlate(messages, inputs, until=end)
    if by_id(fast(messages, store(), make)) != by_id(offline):
        raise ValueError(f"{truth.fingerprint[:8]}: a fast replay does not equal the offline run")
    single = single_faults(offline, truth.faults)
    # Offline incidents have no writing time; their opening stands in and is not reported.
    paths = {
        OFFLINE: replace(
            tally([Written(c, c.incident.opened_at) for c in offline], truth.faults, single),
            delays=(),
        )
    }
    start = rows["interval_start"].min()
    if not isinstance(start, datetime):
        raise ValueError("no telemetry")
    lived = live(messages, store(), make, start=start, end=end)
    paths[LIVE] = tally_live(lived, offline, truth.faults, single)
    return truth.fingerprint, alarm_delays(messages, truth.faults), paths


def by_id(found: Iterable[Correlated]) -> dict[str, Correlated]:
    return {c.incident.incident_id: c for c in found}


def _delay(delays: Sequence[float]) -> str:
    if not delays:
        return "n/a"
    return f"{np.median(delays):.1f} ({sum(d <= 2 for d in delays)}/{len(delays)})"  # noqa: PLR2004 - goal 2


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
            f"| {name} | {t.incidents} | {t.false / days:.2f} | {t.several}/{t.single} "
            f"({t.several / t.single:.1%}) | {t.root_first}/{t.single} "
            f"({t.root_first / t.single:.1%}) | {_delay(t.delays)} | {t.differ} "
            f"| {f'{t.withdrawn}/{t.shown} ({t.withdrawn / t.shown:.1%})' if t.shown else 'n/a'} |"
        )
    return "\n".join([*lines, ""])


def run(data_dir: Path, schedules: int, workers: int) -> str:
    """Measure, log one MLflow run; returns the report. Raises as `score`."""
    seeds = [None, *DEVELOPMENT[:schedules]]
    # Read by polars when a worker imports it: the workers share the cores.
    os.environ["POLARS_MAX_THREADS"] = str(max(1, (os.cpu_count() or 1) // workers))
    context = multiprocessing.get_context("spawn")
    with ProcessPoolExecutor(workers, mp_context=context) as pool:
        scored = list(pool.map(score, [data_dir] * len(seeds), seeds))
    paths = {name: sum((p[name] for _, _, p in scored), Tally()) for name in scored[0][2]}
    names = [
        fingerprint[:8] if seed is None else f"{seed}"
        for seed, (fingerprint, _, _) in zip(seeds, scored, strict=True)
    ]
    days = len(splits.days(splits.Split.VALIDATION)) * len(seeds)
    md = render(names, [d for _, delays, _ in scored for d in delays], paths, days)
    with tracking.start_run(tune.EXPERIMENT, run_name="live-speed"):
        snapshot = data_prep.snapshot(data_dir, splits.days(splits.Split.VALIDATION))
        mlflow.set_tags({**tracking.validation_tags(snapshot), "role": "live-speed"})
        mlflow.log_param("schedules", ",".join(names))
        mlflow.log_text(md, "report.md")
    return md


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawTextHelpFormatter)
    ap.add_argument("--schedules", type=int, default=8, help="development seeds beside the stored")
    ap.add_argument("--workers", type=int, default=4)
    ap.add_argument("--data-dir", type=Path, default=Path("data"))
    args = ap.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
    try:
        sys.stdout.write(run(args.data_dir, args.schedules, args.workers))
    except cli.RUN_ERRORS as exc:
        log.error("%s", exc)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
