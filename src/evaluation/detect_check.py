"""Milestone 2 Definition of done: the Spark job's alarms equal offline scoring (step 9).

    make detect-check ARGS="--day 2013-12-03"     # runs this in the detector image
    python -m evaluation.detect_check --day 2013-12-03 [--data-dir data] [--timeout 900]

Needs the stack and the detector job (`make up`, `make detect`), and reads the job's checkpoint
(mounted read-only). For one validation day under a new replay run ID:

1. Replays the day after its history, under the rule of `streaming.offline.features_for`:
   history days from an earlier split clean, from the day's split with its SYNTHETIC faults.
2. Waits until the job has committed a micro-batch that reaches the topic's end offsets after
   the replay (Spark's commit log: a batch is committed after its alarms are stored).
3. Scores the same rows offline with the same champion (`streaming.scoring.Scorer`, same code,
   same libraries: this runs in the detector image), on one frame holding the day and its
   history.
4. Compares the day's alarms: the same IDs, and per ID the same score (exactly: no tolerance,
   `DECISIONS.md` 2026-11-27) and KPIs; then the validation report (`evaluation.report`) of
   each set against the ground truth, which must be identical too.
5. Stores the streamed alarms' totals for the day (faults, detected, delay, false incidents;
   no fault labels) in Postgres `detection_reports`, for Grafana's detection dashboard.

Exit 0 only if everything matches. Validation days only (Rule 7); the ground truth is read only
through `evaluation.report.score` (Rule 6).
"""

from __future__ import annotations

import argparse
import json
import logging
import sys
import time
import uuid
from dataclasses import dataclass
from datetime import date
from pathlib import Path
from typing import TYPE_CHECKING, Any

import polars as pl
import psycopg
from confluent_kafka import KafkaException
from psycopg import sql

from common import alarms, kafka, splits, telemetry
from common.db import DbConfigError, DbSettings, Role, insert_into
from evaluation import metrics, report
from models import cli
from producer import milan, replay
from streaming import features, job, offline, scoring

if TYPE_CHECKING:
    from mlflow import MlflowClient

log = logging.getLogger("evaluation.detect_check")

POLL_S = 5.0
SHOWN = 20  # differences listed in the report


class CheckError(RuntimeError):
    pass


# What a check on the running stack reports instead of a traceback.
CHECK_ERRORS = (
    CheckError,
    DbConfigError,
    psycopg.Error,
    KafkaException,
    OSError,
    *cli.RUN_ERRORS,
)


@dataclass(frozen=True)
class Plan:
    """How the day's rows are replayed: `clean` days (an earlier split's history), then
    `injected` days (history from the day's split, then the day), under one run ID."""

    clean: list[date]
    injected: list[date]


def plan(day: date, history: list[date]) -> Plan:
    """`history`: `offline.history_days`, which must reach the day without a gap (a replay
    sends a run of consecutive days). Raises CheckError otherwise."""
    if history and (day - history[0]).days != len(history):
        raise CheckError(f"the history before {day} has an unprocessed day: {history}")
    clean, same = offline.split_history(history, splits.split_of(day))
    return Plan(clean, [*same, day])


@dataclass(frozen=True)
class Report:
    day: date
    run: str
    streamed: int  # alarms on the day
    offline: int
    differences: list[str]
    result: metrics.Result  # validation result of the streamed alarms
    detector_version: str

    @property
    def ok(self) -> bool:
        return not self.differences

    @property
    def validation_report(self) -> str:  # equal to the offline one unless listed as a difference
        return _render_result(self.result, self.day)


def compare(streamed: pl.DataFrame, offline_: pl.DataFrame) -> list[str]:
    """Differences between two alarm sets (`scoring.NO_ALARMS` columns): IDs only in one set,
    then per shared ID any score (exact) or KPI difference."""
    out: list[str] = []
    s_ids, o_ids = set(streamed["alarm_id"]), set(offline_["alarm_id"])
    out += [f"only streamed: {i}" for i in sorted(s_ids - o_ids)]
    out += [f"only offline: {i}" for i in sorted(o_ids - s_ids)]
    both = streamed.join(offline_, on="alarm_id", suffix="_offline").sort("alarm_id")
    for row in both.iter_rows(named=True):
        if row["score"] != row["score_offline"]:
            out.append(f"{row['alarm_id']}: score {row['score']!r} vs {row['score_offline']!r}")
        if row["kpis"] != row["kpis_offline"]:
            out.append(f"{row['alarm_id']}: kpis {row['kpis']} vs {row['kpis_offline']}")
    return out


def render(r: Report) -> str:
    verdict = "MATCH" if r.ok else f"MISMATCH ({len(r.differences)} differences)"
    lines = [
        f"# Detector parity check: {r.day} (validation, SYNTHETIC faults): {verdict}",
        "",
        f"Replay run `{r.run}`. Alarms on the day: streamed {r.streamed}, offline {r.offline}.",
        "",
    ]
    lines += [f"- {d}" for d in r.differences[:SHOWN]]
    if len(r.differences) > SHOWN:
        lines.append(f"- … {len(r.differences) - SHOWN} more")
    return "\n".join(lines) + "\n\n" + r.validation_report


def committed_offsets(checkpoint: Path) -> dict[int, int]:
    """Per `telemetry.raw` partition, the end offset of the job's latest committed micro-batch
    (Spark's checkpoint: `commits/<N>` marks batch N done, `offsets/<N>` ends with its source
    offsets as JSON); empty before the first commit."""
    commits = [int(f.name) for f in (checkpoint / "commits").glob("[0-9]*")]
    if not commits:
        return {}
    last_line = (checkpoint / "offsets" / str(max(commits))).read_text().strip().splitlines()[-1]
    return {int(p): int(o) for p, o in json.loads(last_line)[telemetry.TOPIC_RAW].items()}


def wait_for_stream(checkpoint: Path, ends: dict[int, int], timeout_s: float) -> None:
    """Until the job has committed a micro-batch at or past `ends` in every partition."""
    deadline = time.monotonic() + timeout_s
    while True:
        done = committed_offsets(checkpoint)
        behind = sum(max(0, end - done.get(p, 0)) for p, end in ends.items())
        if not behind:
            return
        if time.monotonic() > deadline:
            raise CheckError(
                f"the detector is {behind} messages behind after {timeout_s:.0f} s: is it "
                "running (make detect)?"
            )
        time.sleep(POLL_S)


def streamed_alarms(conn: psycopg.Connection[Any], run: str, day: date) -> pl.DataFrame:
    start, end = milan.window([day])
    query = sql.SQL(
        "SELECT {} FROM {} WHERE replay_run_id = %s AND interval_start >= %s"
        " AND interval_start < %s"
    ).format(
        sql.SQL(", ").join(map(sql.Identifier, scoring.NO_ALARMS.columns)),
        sql.Identifier(job.ALARMS),
    )
    rows = conn.execute(query, (run, start, end)).fetchall()
    return pl.DataFrame(rows, schema=scoring.NO_ALARMS.schema, orient="row")


def _send_days(
    data_dir: Path,
    producer: Any,
    days: list[date],
    run: str,
    *,
    inject: bool,
    final_eval: bool = False,
    pacer: replay.Pacer | None = None,
) -> int:
    """Replay `days` as part of `run` (None: as fast as it goes); returns the rows sent.
    CheckError if any was not delivered."""
    if not days:
        return 0
    summary = replay.run(
        data_dir,
        days[0],
        days[-1],
        producer,
        pacer or replay.Pacer(speed=0),
        # The injected days' change events go to Postgres, as `make replay --inject` logs them:
        # the streaming correlator reads them there.
        options=replay.ReplayOptions(
            replay_run_id=run,
            final_eval=final_eval,
            inject=inject,
            log_operational=replay.postgres_operational_logger,
        ),
    )
    if summary.failed or summary.dead_lettered or summary.delivered != summary.sent:
        raise CheckError(
            f"replay {run} {days[0]}..{days[-1]}: sent {summary.sent}, delivered "
            f"{summary.delivered}, failed {summary.failed}, dead-lettered {summary.dead_lettered}"
        )
    return summary.sent


def run_id(prefix: str, day: date) -> str:
    return f"{prefix}-{day}-{uuid.uuid4().hex[:8]}"


def send_plan(
    data_dir: Path,
    producer: Any,
    steps: Plan,
    run: str,
    *,
    final_eval: bool = False,
    pacer: replay.Pacer | None = None,
) -> int:
    """Replay the plan as `run`, its injected days by `pacer` (None: as fast as it goes);
    returns the rows sent. CheckError if any was not delivered."""
    sent = _send_days(data_dir, producer, steps.clean, run, inject=False)
    return sent + _send_days(
        data_dir, producer, steps.injected, run, inject=True, final_eval=final_eval, pacer=pacer
    )


def replay_day(
    data_dir: Path,
    checkpoint: Path,
    day: date,
    cfg: features.Config,
    *,
    prefix: str,
    timeout_s: float,
    final_eval: bool = False,
) -> str:
    """Replay a validation `day` (with `final_eval`: a test day, and only those, Rule 7) after
    its history (`plan`) under a new run ID `<prefix>-<day>-<hex>`, then wait until the detector
    job has committed past it; returns the run ID. Raises ValueError for a day of another split,
    CheckError (a failed row, a gap in the history, the job not catching up)."""
    from confluent_kafka import Producer as KafkaProducer

    splits.require(day, splits.Split.TEST if final_eval else splits.Split.VALIDATION)
    steps = plan(day, offline.history_days(data_dir, day, cfg))
    run = run_id(prefix, day)
    producer = KafkaProducer(replay.kafka_config(kafka.bootstrap_servers()))
    sent = send_plan(data_dir, producer, steps, run, final_eval=final_eval)
    log.info("replayed %d rows as %s; waiting for the detector", sent, run)
    wait_for_stream(checkpoint, job.topic_end_offsets(), timeout_s)
    return run


def _render_result(result: metrics.Result, day: date) -> str:
    return report.render(result, title=f"Validation report, {day}")


REPORTS = "detection_reports"  # infra/db/004_detection_health.sql


def report_row(r: Report) -> dict[str, object]:
    """`r` as a `detection_reports` row (column -> value): totals only, no fault labels."""
    s = r.result.overall
    return {
        "replay_run_id": r.run,
        "day": r.day,
        "detector_version": r.detector_version,
        "faults": s.faults,
        "unobservable": s.unobservable,
        "detected": s.detected,
        "delay_median": s.delay.value,
        "delay_low": s.delay.low,
        "delay_high": s.delay.high,
        "incidents": r.result.incidents,
        "false_incidents": r.result.false_incidents,
        "parity": r.ok,
    }


def store(conn: psycopg.Connection[Any], r: Report) -> None:
    row = report_row(r)
    query = insert_into(REPORTS, list(row)) + sql.SQL(" ON CONFLICT DO NOTHING")
    with conn.transaction():
        conn.execute(query, tuple(row.values()))


def run_check(
    data_dir: Path, checkpoint: Path, day: date, scorer: scoring.Scorer, *, timeout_s: float
) -> Report:
    """`checkpoint`: the detector job's (read-only)."""
    run = replay_day(
        data_dir, checkpoint, day, scorer.spec.config, prefix="detect-check", timeout_s=timeout_s
    )
    with DbSettings.from_env(Role.READONLY).connect() as conn:
        streamed = streamed_alarms(conn, run, day)
    # Loaded only now, the same rule as the replay's, so it never sits beside the replay's copy.
    rows = offline.telemetry_with_history(data_dir, [day], inject=True, cfg=scorer.spec.config).rows
    frame = offline.features_of(rows, [day], scorer.spec.reference, scorer.spec.config)
    offline_ = scorer.alarms(frame, run)
    differences = compare(streamed, offline_)
    gaps = report.gaps(frame)
    result, offline_result = (
        report.score(data_dir, a, days=[day], gaps=gaps)[0] for a in (streamed, offline_)
    )
    if _render_result(result, day) != _render_result(offline_result, day):
        differences.append("the validation reports differ")
    return Report(
        day,
        run,
        streamed.height,
        offline_.height,
        differences,
        result=result,
        detector_version=scorer.detector_version,
    )


def job_scorer(client: MlflowClient, checkpoint: Path, cache: Path) -> scoring.Scorer:
    """The scorer of the detector version the job pinned to `checkpoint`, not the champion's:
    after a promotion without a job restart they differ, and checking the job against the
    champion would report every alarm as a difference. Raises CheckError if no version is
    pinned or the pinned one cannot be loaded (naming both versions)."""
    from mlflow.exceptions import MlflowException

    from models import tracking

    pinned = job.pinned_version(checkpoint)
    if pinned is None:
        raise CheckError(f"no detector version pinned to {checkpoint}: start the job (make detect)")
    model, version = alarms.parse_model_version(pinned)
    current = tracking.champion(client)
    champion = "none" if current is None else alarms.model_version(model, current.version)
    try:
        loaded = tracking.load_version(client, version, cache=cache)
    except (MlflowException, OSError, ValueError) as exc:
        raise CheckError(f"job runs {pinned}, champion is {champion}: {exc}") from exc
    if pinned != champion:
        log.warning("job runs %s, champion is %s: checking the job's version", pinned, champion)
    return scoring.Scorer.of(loaded, model)


def main(argv: list[str] | None = None) -> int:
    from mlflow import MlflowClient

    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawTextHelpFormatter)
    ap.add_argument("--day", type=date.fromisoformat, required=True)
    ap.add_argument("--data-dir", type=Path, default=Path("data"))
    ap.add_argument("--checkpoint", type=Path, default=Path(job.DEFAULT_CHECKPOINT))
    ap.add_argument("--timeout", type=float, default=900.0, help="seconds to wait for the job")
    args = ap.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(name)s %(message)s")
    try:
        scorer = job_scorer(MlflowClient(), args.checkpoint, Path(job.DEFAULT_MODEL_CACHE))
        r = run_check(args.data_dir, args.checkpoint, args.day, scorer, timeout_s=args.timeout)
    except CHECK_ERRORS as exc:
        log.error("%s", exc)
        return 1
    print(render(r), flush=True)  # the verdict first: a failed store must not hide it
    try:
        with DbSettings.from_env(Role.PIPELINE_WRITER).connect() as conn:
            store(conn, r)
    except (DbConfigError, psycopg.Error) as exc:
        log.error("the day's totals were not stored in %s (make db-migrate?): %s", REPORTS, exc)
        return 1
    return 0 if r.ok else 1


if __name__ == "__main__":
    sys.exit(main())
