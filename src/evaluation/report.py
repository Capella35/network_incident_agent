"""Validation report for a detector (milestone 2, step 5): Markdown table + MLflow artifact.

    python -m evaluation.report --threshold 4 [--start 2013-12-02] [--end 2013-12-15]

Scores validation days with SYNTHETIC faults injected (`streaming.offline.features_for`), using
the z-score baseline at a fixed threshold (nothing to fit; Step 6 tunes every candidate and
calls `evaluation.metrics` directly). Then matches alarms to the ground truth and logs the
report, its metrics, and the per-fault outcomes to the MLflow experiment `detector-evaluation`.
Validation days only (Rule 7).
"""

from __future__ import annotations

import argparse
import logging
import sys
from collections.abc import Sequence
from dataclasses import asdict, fields
from datetime import date
from pathlib import Path
from typing import Any

import mlflow
import polars as pl

from common import splits, telemetry
from evaluation import ground_truth, metrics
from models import cli, detectors, tracking
from producer import data_prep, replay, topology
from streaming import offline

log = logging.getLogger("evaluation.report")

EXPERIMENT = "detector-evaluation"
CANDIDATE = "zscore"


VALIDATION_SPLIT = "validation (tuning used these days: optimistic until Milestone 6)"


def pct(v: float | None) -> str:
    """A report share as a percentage, or n/a."""
    return "n/a" if v is None else f"{v:.1%}"


def _rate(s: metrics.Summary) -> str:
    return pct(s.detection_rate)


def num(v: float | None) -> str:
    """A report number to 2 decimals, or n/a."""
    return "n/a" if v is None else f"{v:.2f}"


def delay_text(m: metrics.Median) -> str:
    def bound(v: int | None) -> str:
        return "n/a" if v is None else str(v)

    value = "not reached" if m.value is None else str(m.value)
    return f"{value} [{bound(m.low)}, {bound(m.high)}]"


def render(result: metrics.Result, *, title: str) -> str:
    """The report as Markdown: one row per fault type plus the overall row."""
    days = result.days
    lines = [
        f"# {title}",
        "",
        f"Days measured: {days[0]} .. {days[-1]} ({len(days)} days). Faults are SYNTHETIC; "
        f"topology and latency / load / drop KPIs are SYNTHETIC or MODELED.",
        "",
        f"Delay: Kaplan-Meier median in intervals ({telemetry.INTERVAL_MINUTES} min) from onset "
        f"to first matching alarm [{metrics.CONFIDENCE:.0%} CI, n/a: undefined]; missed faults "
        "censored.",
        "",
        "| Fault type | Faults | Unobservable | Detected | Detection rate | Median delay [CI] |",
        "|---|---:|---:|---:|---:|---|",
    ]
    rows = [*result.by_type.items(), ("**overall**", result.overall)]
    lines += [
        f"| {n} | {s.faults} | {s.unobservable} | {s.detected} | {_rate(s)} "
        f"| {delay_text(s.delay)} |"
        for n, s in rows
    ]
    lines += [
        "",
        f"Incidents (provisional M2 grouping): {result.incidents}; false incidents: "
        f"{result.false_incidents} ({result.false_per_day:.2f} per day).",
    ]
    return "\n".join(lines) + "\n"


def _comparison_row(name: str, r: metrics.Result) -> str:
    median, worst = metrics.caught_delays(r.outcomes)
    return (
        f"| {name} | {r.overall.detected}/{r.overall.observable} | {r.false_per_day:.2f} | "
        f"{delay_text(r.overall.delay)} | {median} | {worst} |"
    )


def comparison_table(results: dict[str, metrics.Result]) -> str:
    """Markdown: one row per detector (the union ablation, the milestone validation report)."""
    head = [
        "| Detector | Faults detected | False incidents/day | KM median delay [CI] "
        "| Median delay, detected | Worst delay |",
        "|---|---:|---:|---|---:|---:|",
    ]
    return "\n".join([*head, *(_comparison_row(n, r) for n, r in results.items())]) + "\n"


def rows_csv(rows: Sequence[Any], row_type: type[Any]) -> str:
    """`row_type` dataclass rows as CSV, one column per field (the header even with no rows)."""
    columns = [f.name for f in fields(row_type)]
    return pl.DataFrame([asdict(r) for r in rows], schema=columns, orient="row").write_csv()


def outcomes_csv(result: metrics.Result) -> str:
    """Every scored fault's outcome as CSV."""
    return rows_csv(result.outcomes, metrics.FaultOutcome)


def _summary_metrics(s: metrics.Summary, suffix: str = "") -> dict[str, float]:
    """Detection rate and KM delay (+ CI bounds) where defined, named `<metric>[.<type>]`."""
    values = {
        "faults": s.faults,
        "detected": s.detected,
        "detection_rate": s.detection_rate,
        "median_delay_intervals": s.delay.value,
        "median_delay_low": s.delay.low,
        "median_delay_high": s.delay.high,
    }
    return {k + suffix: float(v) for k, v in values.items() if v is not None}


def mlflow_metrics(result: metrics.Result) -> dict[str, float]:
    """Overall and per-type metrics for MLflow (the report run and every tuning trial)."""
    out = {
        "incidents": float(result.incidents),
        "false_incidents": float(result.false_incidents),
        "false_incidents_per_day": result.false_per_day,
        **_summary_metrics(result.overall),
    }
    for name, s in result.by_type.items():
        out |= _summary_metrics(s, f".{name}")
    return out


def gaps(features: pl.DataFrame) -> pl.DataFrame:
    """The data-gap rows of a feature frame, shaped as `score(..., gaps=)` takes them."""
    return features.filter("data_gap").select("cell_id", "interval_start")


def score(
    data_dir: Path,
    alarms: pl.DataFrame,
    *,
    days: list[date],
    gaps: pl.DataFrame,
    split: splits.Split = splits.Split.VALIDATION,
) -> tuple[metrics.Result, str]:
    """Score alarms on `split`'s `days` against its ground truth, which is read here and never
    handed out (Rule 6): the entry point for this report, Step 6's tuning, and the final
    evaluation (`evaluation.final_eval`, the only caller with the test split). `gaps`: `cell_id`,
    `interval_start` of the days' data-gap rows. Returns the result and the ground truth's
    fingerprint. Raises ValueError for a day of another split, FileNotFoundError without it."""
    for d in days:
        splits.require(d, split)
    truth = ground_truth.read(data_dir, split)
    index = topology.load_index(data_dir / "processed")
    return metrics.evaluate(
        alarms, truth.faults, days=days, index=index, gaps=gaps
    ), truth.fingerprint


def run(data_dir: Path, days: list[date], threshold: float) -> str:
    """Score the z-score baseline, evaluate, log to MLflow; returns the Markdown report. Raises
    ValueError for a non-validation day, FileNotFoundError / `replay.ReplayError` for missing
    inputs."""
    for d in days:
        splits.require(d, splits.Split.VALIDATION)
    data_prep.require_processed_days(data_dir, splits.Split.VALIDATION)
    frame = offline.features_for(data_dir, days, inject=True).frame
    cfg = detectors.load_config()
    alarms = detectors.alarms(detectors.build(CANDIDATE, cfg).score(frame), threshold, cfg.alarm)
    gap_rows = gaps(frame)
    del frame  # all days' features; not needed for matching
    result, fingerprint = score(data_dir, alarms, days=days, gaps=gap_rows)
    report = render(result, title=f"Detection report: {CANDIDATE}, threshold {threshold:g}")
    with tracking.start_run(EXPERIMENT, run_name=f"{CANDIDATE}@{threshold:g}"):
        mlflow.log_params(
            {
                "candidate": CANDIDATE,
                "threshold": threshold,
                "days": f"{days[0]}..{days[-1]} ({len(days)})",
                "fault_schedule_fingerprint": fingerprint,
            }
        )
        mlflow.log_metrics(mlflow_metrics(result))
        mlflow.log_text(report, "report.md")
        mlflow.log_text(outcomes_csv(result), "fault_outcomes.csv")
        mlflow.set_tags({"synthetic_faults": "yes", "split": str(splits.Split.VALIDATION)})
    return report


def main(argv: list[str] | None = None) -> int:
    validation = splits.days(splits.Split.VALIDATION)
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawTextHelpFormatter)
    ap.add_argument("--data-dir", type=Path, default=Path("data"))
    ap.add_argument("--threshold", type=float, required=True)
    ap.add_argument("--start", type=date.fromisoformat, default=validation[0])
    ap.add_argument("--end", type=date.fromisoformat, default=validation[-1])
    args = ap.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
    try:
        report = run(args.data_dir, replay.days_in_range(args.start, args.end), args.threshold)
    except cli.RUN_ERRORS as exc:
        log.error("%s", exc)
        return 1
    sys.stdout.write(report)
    return 0


if __name__ == "__main__":
    sys.exit(main())
