"""Milestone 3 Definition of done: the streaming correlator's incidents equal the offline
correlation of the same alarms (step 8).

    make correlate-check ARGS="--day 2013-12-03"     # runs this in the detector image
    python -m evaluation.correlate_check --day 2013-12-03 [--data-dir data] [--timeout 1800]
    make correlate-check ARGS="--day 2013-12-16 --final-eval"   # a test day, once (Rule 7)

Needs the stack, the detector job, the correlator and the sink (`make up`, `make detect`,
`make correlate`, `make sink`). For one validation day (with `--final-eval`: one test day, M6
Step 3, whose stored incidents the agent's test-week questions are about) under a new replay
run ID:

1. Replays the day after its history, as `make detect-check` does (`detect_check.plan`).
2. Waits until the detector has committed past the replay (its commit log), then until the
   correlator has written every alarm of the run into an incident (the run finished).
3. Correlates the run's streamed alarms (Postgres `alarms`) offline with
   `correlation.pipeline.correlate`: evidence from the data files by the replay's own rule
   (`offline.telemetry_with_history`), not from Postgres, against the reference packaged with
   the detector version the job pinned; change events from the same replay.
4. Labels the offline incidents with the classifier version the streamed ones name
   (`classification.label.label`, field reports from the same replay; none named: unlabeled).
5. Compares the incidents: the same IDs, and per ID the same alarms, ranked root candidates
   with their scores (exactly, as `make detect-check` compares scores), violations, report
   text, and labels: category, severity, team, label violations, classifier version, and the
   confidence exactly (M4 Step 5).

Exit 0 only on MATCH. The check checks the running correlator's version (its latest heartbeat)
before replaying; a stopped detector, correlator or sink shows only as a timeout (`--timeout`
per stage). Validation days, or test days only with `--final-eval` (Rule 7); no ground truth is
read here.
"""

from __future__ import annotations

import argparse
import logging
import sys
import time
from collections.abc import Callable, Collection, Iterable, Mapping
from dataclasses import dataclass
from datetime import date
from pathlib import Path
from typing import Any

import polars as pl
import psycopg
from psycopg import sql

from classification.label import Label, Labeler, label
from common import alarms, splits
from common.alarms import AlarmMessage
from common.db import DbSettings, Role
from common.telemetry import INTERVAL
from correlation import evidence
from correlation.config import correlator_version, load_settings
from correlation.pipeline import correlate
from correlation.rank import Inputs, evidence_lookback
from correlation.service import PgStore, load_labeler
from evaluation import detect_check
from producer import milan, topology
from streaming import features, job, offline

log = logging.getLogger("evaluation.correlate_check")


@dataclass(frozen=True)
class Incident:
    """What parity compares of one incident: what the correlator stores of it."""

    alarm_ids: tuple[str, ...]  # sorted
    candidates: tuple[dict[str, Any], ...]  # ranked, as stored (`Candidate.as_json`)
    violations: tuple[str, ...]
    reported_description: str | None
    label: Label | None


_COMPARED = ("alarm_ids", "candidates", "violations", "reported_description", "label")


@dataclass(frozen=True)
class Report:
    day: date
    run: str
    alarms: int
    streamed: int  # incidents
    offline: int
    classifier: str | None  # the version that labeled the run; None: unlabeled
    differences: list[str]

    @property
    def ok(self) -> bool:
        return not self.differences


def compare(streamed: dict[str, Incident], offline_: dict[str, Incident]) -> list[str]:
    """Every difference between the two sides, keyed by incident ID; empty on MATCH."""
    out = [f"only streamed: {i}" for i in sorted(streamed.keys() - offline_.keys())]
    out += [f"only offline: {i}" for i in sorted(offline_.keys() - streamed.keys())]
    for i in sorted(streamed.keys() & offline_.keys()):
        s, o = streamed[i], offline_[i]
        for name in _COMPARED:
            if getattr(s, name) != getattr(o, name):
                out.append(f"{i}: {name} differ")
    return out


def render(r: Report) -> str:
    verdict = "MATCH" if r.ok else f"MISMATCH ({len(r.differences)} differences)"
    lines = [
        f"# Correlator parity check: {r.day} ({splits.split_of(r.day)}, SYNTHETIC faults): "
        f"{verdict}",
        "",
        f"Replay run `{r.run}`. Alarms of the run: {r.alarms}. Incidents: streamed {r.streamed}, "
        f"offline {r.offline}. Labeled by: {r.classifier or 'no classifier (unlabeled)'}.",
    ]
    if r.differences:
        lines += ["", *(f"- {d}" for d in r.differences[: detect_check.SHOWN])]
    if len(r.differences) > detect_check.SHOWN:
        lines.append(f"- … {len(r.differences) - detect_check.SHOWN} more")
    return "\n".join(lines) + "\n"


def streamed_incidents(
    conn: psycopg.Connection[Any], run: str, version: str
) -> dict[str, Incident]:
    query = sql.SQL(
        "SELECT i.incident_id, array_agg(ia.alarm_id), i.root_candidates, "
        "i.constraint_violations, i.reported_description, {} FROM incidents i "
        "JOIN incident_alarms ia USING (incident_id, correlator_version) "
        "WHERE i.replay_run_id = %s AND i.correlator_version = %s GROUP BY i.incident_id"
    ).format(sql.SQL(", ").join(sql.Identifier("i", c) for c in Label.STORED))
    rows = conn.execute(query, (run, version)).fetchall()
    # Sorted here, not by array_agg: the database's collation may order IDs unlike Python.
    return {
        r[0]: Incident(tuple(sorted(r[1])), tuple(r[2]), tuple(r[3]), r[4], Label.of_row(r[5:]))
        for r in rows
    }


def classifier_of(streamed: dict[str, Incident]) -> str | None:
    """The one classifier version that labeled the streamed incidents (None: unlabeled).
    CheckError if they name more than one, or only some are labeled (a correlator restarted
    on a new champion during the run)."""
    versions = {None if i.label is None else i.label.classifier_version for i in streamed.values()}
    if len(versions) > 1:
        shown = sorted(v or "unlabeled" for v in versions)
        raise detect_check.CheckError(f"the run's incidents were labeled by {shown}: replay again")
    return next(iter(versions), None)


def require_running(conn: psycopg.Connection[Any], version: str) -> None:
    """CheckError unless the correlator's latest heartbeat is of `version` (the settings this
    check correlates with): incidents of another version would never appear."""
    row = conn.execute(
        "SELECT correlator_version FROM correlator_heartbeats ORDER BY at DESC LIMIT 1"
    ).fetchone()
    if row is None:
        raise detect_check.CheckError("the correlator has never run: start it (make correlate)")
    if row[0] != version:
        raise detect_check.CheckError(
            f"the correlator runs {row[0]}, this check correlates with {version}: restart it "
            "with the current settings (make correlate)"
        )


def wait_for_correlator(store: PgStore, run: str, version: str, timeout_s: float) -> int:
    """Until the correlator has every stored alarm of `run` in an incident of `version` (it
    finished the run); returns their number. Raises CheckError on timeout."""
    deadline = time.monotonic() + timeout_s
    while True:
        pending, written = store.unwritten(run, version)
        if not pending:  # the detector has caught up: no alarms at all is a finished run too
            return len(written)
        if time.monotonic() > deadline:
            raise detect_check.CheckError(
                f"{len(pending)} alarms of {run} are in no incident after {timeout_s:.0f} s: are "
                "the correlator and the sink running (make correlate, make sink)?"
            )
        time.sleep(detect_check.POLL_S)


def offline_incidents(
    data_dir: Path,
    day: date,
    stored: list[AlarmMessage],
    spec: features.Spec,
    labeler: Labeler | None,
    *,
    final_eval: bool = False,
) -> dict[str, Incident]:
    """The offline correlation of `stored` (the run's alarms), evidence and field reports from
    the data files (a test `day` needs `final_eval`), labeled by `labeler` (None: unlabeled)."""
    if not stored:
        return {}
    loaded = offline.telemetry_with_history(
        data_dir, [day], inject=True, cfg=spec.config, final_eval=final_eval
    )
    # `evidence.frame` is row by row: rows before the earliest window add nothing.
    first = min(a.interval_start for a in stored) - evidence_lookback()
    rows = loaded.rows.filter(pl.col("interval_start") >= first)
    inputs = Inputs(
        index=topology.load_index(data_dir / "processed"),
        evidence=evidence.frame(rows, spec.reference, spec.config),
        changes=loaded.change_events,
        settings=load_settings(),
        power=loaded.power_events,
    )
    reports = loaded.field_reports
    del loaded, rows
    until = milan.window([day])[1] - INTERVAL  # the replay's last interval
    ranked = [(c, inputs) for c in correlate(stored, inputs, until=until)]
    return {
        w.correlated.incident.incident_id: Incident(
            tuple(sorted(w.correlated.incident.alarm_ids)),
            tuple(x.as_json() for x in w.correlated.ranking.candidates),
            w.correlated.ranking.violations,
            w.reported_description,
            w.label,
        )
        for w in label(ranked, reports, labeler)
    }


@dataclass(frozen=True)
class Untouched:
    """What human actions left alone: IDs of `streamed` and `offline` incidents to compare, and
    of the offline `neighbors` that took in alarms an acted-on incident could no longer take
    (a known limit, milestone 17)."""

    streamed: set[str]
    offline: set[str]
    neighbors: set[str]


def untouched(
    streamed: Mapping[str, Collection[str]],
    offline_: Mapping[str, Collection[str]],
    decided: Iterable[str],
) -> Untouched:
    """Both sides (ID -> alarm IDs) without the `decided` incidents, the offline ones sharing an
    alarm with those, and the streamed ones sharing an alarm with either or with a neighbor."""
    acted = {a for i in decided if i in streamed for a in streamed[i]}
    alone = {i for i, ids in offline_.items() if acted.isdisjoint(ids)}
    touched = acted | {a for i, ids in offline_.items() if i not in alone for a in ids}
    mixed = {a for ids in streamed.values() if not touched.isdisjoint(ids) for a in ids}
    neighbors = {i for i in alone if not mixed.isdisjoint(offline_[i])}
    touched |= {a for i in neighbors for a in offline_[i]}
    left = {i for i, ids in streamed.items() if touched.isdisjoint(ids)}
    return Untouched(left, alone - neighbors, neighbors)


@dataclass(frozen=True)
class Sides:
    """A finished run's incidents, and the offline correlation of its alarms."""

    streamed: dict[str, Incident]
    offline: dict[str, Incident]
    alarms: int
    classifier: str | None


def collect(
    data_dir: Path,
    day: date,
    run: str,
    spec: features.Spec,
    *,
    load: Callable[[str], Labeler],
    timeout_s: float,
    final_eval: bool = False,
) -> Sides:
    """Waits until the correlator has every alarm of `run` in an incident; the rest as
    `run_check`."""
    version = correlator_version(load_settings())
    with DbSettings.from_env(Role.READONLY).connect() as conn:
        conn.autocommit = True  # each poll sees the correlator's latest writes
        store = PgStore(conn, None)
        log.info("waiting for the correlator to finish %s", run)
        n_alarms = wait_for_correlator(store, run, version, timeout_s)
        streamed = streamed_incidents(conn, run, version)
        stored = store.alarms(run)
    classifier = classifier_of(streamed)
    labeler = None if classifier is None else load(alarms.parse_model_version(classifier)[1])
    offline_ = offline_incidents(data_dir, day, stored, spec, labeler, final_eval=final_eval)
    return Sides(streamed, offline_, n_alarms, classifier)


def report(day: date, run: str, s: Sides, differences: list[str]) -> Report:
    return Report(day, run, s.alarms, len(s.streamed), len(s.offline), s.classifier, differences)


def run_check(
    data_dir: Path,
    checkpoint: Path,
    day: date,
    spec: features.Spec,
    *,
    load: Callable[[str], Labeler],
    timeout_s: float,
    final_eval: bool = False,
) -> Report:
    """`checkpoint`: the detector job's (read-only); `spec`: its pinned version's feature spec;
    `load`: a classifier by registered version number (`correlation.service.load_labeler`);
    `final_eval`: `day` is a test day (Rule 7)."""
    version = correlator_version(load_settings())
    with DbSettings.from_env(Role.READONLY).connect() as conn:
        require_running(conn, version)  # before a replay that would wait for nothing
    run = detect_check.replay_day(
        data_dir,
        checkpoint,
        day,
        spec.config,
        prefix="correlate-check",
        timeout_s=timeout_s,
        final_eval=final_eval,
    )
    sides = collect(data_dir, day, run, spec, load=load, timeout_s=timeout_s, final_eval=final_eval)
    return report(day, run, sides, compare(sides.streamed, sides.offline))


def main(argv: list[str] | None = None) -> int:
    from mlflow import MlflowClient

    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawTextHelpFormatter)
    ap.add_argument("--day", type=date.fromisoformat, required=True)
    ap.add_argument("--data-dir", type=Path, default=Path("data"))
    ap.add_argument("--checkpoint", type=Path, default=Path(job.DEFAULT_CHECKPOINT))
    ap.add_argument("--timeout", type=float, default=1800.0, help="seconds to wait per stage")
    ap.add_argument("--final-eval", action="store_true", help="a test day, once (Rule 7)")
    args = ap.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(name)s %(message)s")
    try:
        client, cache = MlflowClient(), Path(job.DEFAULT_MODEL_CACHE)
        # Only its feature spec: the model itself is not needed (nor kept) here.
        spec = detect_check.job_scorer(client, args.checkpoint, cache).spec
        r = run_check(
            args.data_dir,
            args.checkpoint,
            args.day,
            spec,
            load=lambda version: load_labeler(client, version, cache=cache),
            timeout_s=args.timeout,
            final_eval=args.final_eval,
        )
    except detect_check.CHECK_ERRORS as exc:
        log.error("%s", exc)
        return 1
    print(render(r), flush=True)
    return 0 if r.ok else 1


if __name__ == "__main__":
    sys.exit(main())
