"""One day through the real pipeline at a live pace (milestone 17): what an operator sees.

    make live-check ARGS="--day 2013-12-06"     # about 4 hours; runs this in the detector image
    python -m evaluation.live_check --day 2013-12-06 [--interval-seconds 100] [--data-dir data]

Needs what `make correlate-check` needs (the detector, the correlator and the sink running). The
day's history is replayed as fast as it goes; the day itself one 10-minute interval every
`--interval-seconds`, which must leave the correlator its quiet time. Meanwhile every version of
every incident is read from Postgres as it is stored. An operator may act on incidents of the run
in the console: this check never does (Rule 4).

Passes (exit 0) only if:
- the incidents at the end equal the offline correlation of the same alarms, as
  `correlate_check` compares them, labels included. What follows from a human's action is left
  out and counted (`correlate_check.untouched`): an acted-on incident keeps its alarms, and later
  ones open another or, rarely, join a neighbor;
- no incident changed after a human acted on it.

Reported beside: the time from a first alarm's telemetry reaching Postgres to its incident being
stored, how many versions incidents had, and how many were withdrawn. Validation days (Rule 7),
SYNTHETIC faults; no ground truth is read.
"""

from __future__ import annotations

import argparse
import logging
import sys
import threading
import time
from collections.abc import Callable, Iterable, Mapping
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from datetime import date, datetime
from pathlib import Path
from statistics import median
from typing import Any

import psycopg

from common import kafka, splits
from common.db import DbSettings, Role, dict_rows
from common.telemetry import INTERVAL
from correlation.config import correlator_version, load_settings
from correlation.service import load_labeler, load_service_config
from evaluation import correlate_check, detect_check
from producer import milan, replay
from streaming import job, offline

log = logging.getLogger("evaluation.live_check")

POLL_S = 5.0
LAST_READS = 12
FLUSH_S = 60.0
_VERSIONS = (
    "SELECT i.incident_id, i.stored_at, i.opened_at, i.root_node_id, i.fault_category, "
    "i.withdrawn, "
    "(SELECT min(at) FROM incident_audit u WHERE u.incident_id = i.incident_id) AS acted_at, "
    "array(SELECT alarm_id FROM incident_alarms ia WHERE ia.incident_id = i.incident_id "
    "ORDER BY alarm_id) AS alarm_ids "
    "FROM incidents i WHERE i.replay_run_id = %s AND i.correlator_version = %s"
)
# When the telemetry of an incident's first alarm(s) reached Postgres.
_ARRIVED = (
    "SELECT i.incident_id, max(t.ingested_at) FROM incidents i "
    "JOIN incident_alarms ia USING (incident_id) JOIN alarms a USING (alarm_id) "
    "JOIN telemetry_raw t ON t.replay_run_id = a.replay_run_id AND t.cell_id = a.cell_id "
    "AND t.interval_start = a.interval_start "
    "WHERE i.replay_run_id = %s AND a.interval_start = i.opened_at GROUP BY i.incident_id"
)


@dataclass(frozen=True)
class Version:
    """An incident as stored at `stored_at`."""

    stored_at: datetime
    opened_at: datetime
    alarm_ids: tuple[str, ...]
    root: str
    category: str | None


@dataclass
class Watch:
    """Every version of the run's incidents, as they were seen."""

    versions: dict[str, list[Version]] = field(default_factory=dict)
    withdrawn: set[str] = field(default_factory=set)
    decided: dict[str, Version | None] = field(default_factory=dict)  # as first seen acted on
    changed_after: set[str] = field(default_factory=set)  # of those: changed after the action

    def see(self, rows: Iterable[Mapping[str, Any]]) -> None:
        for r in rows:
            i = r["incident_id"]
            now = None if r["withdrawn"] else self._version(r)
            if now is None:
                self.withdrawn.add(i)
            else:
                self.withdrawn.discard(i)
                self._keep(i, now)
            if r["acted_at"] is None:
                continue
            if i not in self.decided:
                log.info("%s: a human acted on it", i)
                self.decided[i] = now
            # By the clock too: a change between the action and the first look after it.
            if now is None or now != self.decided[i] or now.stored_at > r["acted_at"]:
                self.changed_after.add(i)

    @staticmethod
    def _version(r: Mapping[str, Any]) -> Version:
        return Version(
            r["stored_at"],
            r["opened_at"],
            tuple(r["alarm_ids"]),
            r["root_node_id"],
            r["fault_category"],
        )

    def _keep(self, i: str, now: Version) -> None:
        seen = self.versions.setdefault(i, [])
        if not seen or seen[-1] != now:
            seen.append(now)
            log.info(
                "%s version %d: %d alarms, root %s, %s",
                *(i, len(seen), len(now.alarm_ids), now.root, now.category),
            )


def watch(connect: Callable[[], Any], run: str, version: str, stop: threading.Event) -> Watch:
    """Reads the run's incidents every `POLL_S` until `stop`, and once more after it. A failed
    read is tried again (the run is hours long), after `stop` at most `LAST_READS` times."""
    found, failed = Watch(), 0
    while True:
        last = stop.is_set()
        try:
            with connect() as conn:
                found.see(dict_rows(conn, _VERSIONS, (run, version)))
            if last:
                return found
        except psycopg.Error as exc:
            failed += last
            if failed >= LAST_READS:
                raise
            log.warning("reading the incidents again after %s", type(exc).__name__)
        if last:
            time.sleep(POLL_S)
        else:
            stop.wait(POLL_S)


@dataclass(frozen=True)
class Report:
    parity: correlate_check.Report
    compared: int  # streamed incidents compared with the offline ones
    neighbors: int  # offline incidents that took in an acted-on one's later alarms
    watched: Watch
    delays: list[float]  # seconds, incidents opened on the paced day
    interval_seconds: float

    @property
    def ok(self) -> bool:
        return self.parity.ok and not self.watched.changed_after and not self.neighbors


def render(r: Report) -> str:
    w = r.watched
    counts = [len(v) for v in w.versions.values()]
    acted = (
        f"{len(w.decided)} acted on by a human; changed afterwards: {len(w.changed_after)}"
        if w.decided
        else "No human acted on an incident: that nothing changes one afterwards was NOT checked"
    )
    delay = (
        f"median {median(r.delays):.0f} s, longest {max(r.delays):.0f} s "
        f"({len(r.delays)} incidents; an interval is {r.interval_seconds:.0f} s)"
        if r.delays
        else "no incident opened on the day"
    )
    return "\n".join(
        [
            f"# Live check: {'PASSED' if r.ok else 'FAILED'}",
            "",
            correlate_check.render(r.parity).rstrip("\n"),
            "",
            f"- Compared with offline: {r.compared} of {r.parity.streamed} incidents (the others "
            "follow from a human's action).",
            f"- Neighbors that took in later alarms of an incident a human acted on (must be 0): "
            f"{r.neighbors}.",
            f"- {acted}.",
            f"- From a first alarm's telemetry to its incident: {delay}.",
            f"- Incidents shown: {len(w.versions)}; withdrawn: {len(w.withdrawn)}; with more than "
            f"one version: {sum(n > 1 for n in counts)}; most versions: {max(counts, default=0)}.",
            "",
        ]
    )


def paced_replay(
    data_dir: Path, steps: detect_check.Plan, run: str, seconds: float, settle: Callable[[], None]
) -> None:
    """The plan's history as fast as it goes, `settle` once it is delivered, then its last day
    one interval per `seconds`."""
    from confluent_kafka import Producer as KafkaProducer

    producer = KafkaProducer(replay.kafka_config(kafka.bootstrap_servers()))

    def before_pacing() -> None:
        producer.flush(FLUSH_S)
        settle()
        log.info("the history is done: the day starts")

    pacer = replay.Pacer(
        speed=INTERVAL.total_seconds() / 60 / seconds,
        paced_from=milan.window(steps.injected[-1:])[0],
        before_pacing=before_pacing,
    )
    detect_check.send_plan(data_dir, producer, steps, run, pacer=pacer)


def run_check(args: argparse.Namespace) -> Report:
    from mlflow import MlflowClient

    cfg = load_service_config()
    if args.interval_seconds <= cfg.idle_flush_seconds:
        raise detect_check.CheckError(
            f"an interval of {args.interval_seconds:.0f} s leaves no quiet time: the correlator "
            f"waits {cfg.idle_flush_seconds:.0f} s"
        )
    splits.require(args.day, splits.Split.VALIDATION)
    client, cache = MlflowClient(), Path(job.DEFAULT_MODEL_CACHE)
    spec = detect_check.job_scorer(client, args.checkpoint, cache).spec
    version = correlator_version(load_settings())
    connect = DbSettings.from_env(Role.READONLY).connect
    with connect() as conn:
        correlate_check.require_running(conn, version)
    steps = detect_check.plan(args.day, offline.history_days(args.data_dir, args.day, spec.config))
    run = detect_check.run_id("live-check", args.day)
    log.info("replaying %s as %s", args.day, run)
    stop = threading.Event()

    def settle() -> None:
        """Until the detector has scored what was sent and the correlator has stored it: it
        waits for quiet, and for late telemetry."""
        detect_check.wait_for_stream(args.checkpoint, job.topic_end_offsets(), args.timeout)
        time.sleep(cfg.evidence_wait_seconds + 2 * cfg.idle_flush_seconds)

    with ThreadPoolExecutor(1) as pool:
        watching = pool.submit(watch, connect, run, version, stop)
        try:
            paced_replay(args.data_dir, steps, run, args.interval_seconds, settle)
            settle()
            sides = correlate_check.collect(
                args.data_dir,
                args.day,
                run,
                spec,
                load=lambda v: load_labeler(client, v, cache=cache),
                timeout_s=args.timeout,
            )
        finally:
            stop.set()
    watched = watching.result()
    left = correlate_check.untouched(
        {i: x.alarm_ids for i, x in sides.streamed.items()},
        {i: x.alarm_ids for i, x in sides.offline.items()},
        watched.decided,
    )
    ours = {i: x for i, x in sides.streamed.items() if i in left.streamed}
    theirs = {i: x for i, x in sides.offline.items() if i in left.offline}
    parity = correlate_check.report(args.day, run, sides, correlate_check.compare(ours, theirs))
    with connect() as conn:
        rows: list[tuple[Any, ...]] = conn.execute(_ARRIVED, (run,)).fetchall()
    arrived: dict[str, datetime] = {i: at for i, at in rows}
    day_start = milan.window([args.day])[0]
    delays = [
        (v[0].stored_at - arrived[i]).total_seconds()
        for i, v in watched.versions.items()
        if i in arrived and v[0].opened_at >= day_start
    ]
    return Report(parity, len(ours), len(left.neighbors), watched, delays, args.interval_seconds)


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawTextHelpFormatter)
    ap.add_argument("--day", type=date.fromisoformat, required=True)
    ap.add_argument("--interval-seconds", type=float, default=100.0)
    ap.add_argument("--data-dir", type=Path, default=Path("data"))
    ap.add_argument("--checkpoint", type=Path, default=Path(job.DEFAULT_CHECKPOINT))
    ap.add_argument("--timeout", type=float, default=1800.0, help="seconds to wait per stage")
    args = ap.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    try:
        r = run_check(args)
    except detect_check.CHECK_ERRORS as exc:
        log.error("%s", exc)
        return 1
    print(render(r), flush=True)
    return 0 if r.ok else 1


if __name__ == "__main__":
    sys.exit(main())
