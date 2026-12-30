"""The congestion rule member, fit on the train schedule (M11 step 6; specs/03-detection.md).

    python -m models.congestion [--data-dir data]   # make congestion

The member (`detectors.Congestion`) has nothing to fit but its threshold, fixed by a rule set
before measuring (DECISIONS.md 2026-12-29): on the **train schedule only** (the training days with
their SYNTHETIC faults injected, `common.splits` TRAIN), the `detectors.yaml` grid is scanned from
the highest threshold down, and the fit is the lowest one before the member alone first exceeds
`max_false_incidents_per_day`. The champion, the member and their union (`ensemble.union`) are then
scored on the same days and logged to MLflow `detector-tuning` (role `member`); `make promote
ARGS="--candidate congestion"` gates the union on the validation weeks. Train numbers are
optimistic for the champion, which was fit on these weeks: they show the mechanism, not the score.
"""

from __future__ import annotations

import argparse
import logging
import sys
from dataclasses import dataclass
from datetime import date
from pathlib import Path

import mlflow
import numpy as np
import polars as pl
from mlflow.entities import Run

from common import process, splits
from evaluation import metrics, report
from models import cli, detectors, ensemble, tracking, tune
from models.tracking import ALIAS, MODEL
from producer import data_prep
from streaming import features, offline

log = logging.getLogger("models.congestion")

ROLE = "member"  # `detector-tuning` runs of a fitted rule member (never an Optuna study)
CANDIDATE = "congestion"


@dataclass(frozen=True)
class Train:
    frame: pl.DataFrame  # features, training days, SYNTHETIC faults injected
    gaps: pl.DataFrame
    days: list[date]
    snapshot: str


@dataclass(frozen=True)
class Fit:
    threshold: float | None  # None: even the highest grid threshold is over the budget
    scanned: dict[float, metrics.Result]  # each threshold tried, highest first
    fault_schedule: str


def thresholds(p: detectors.CongestionParams) -> list[float]:
    """The grid, highest first."""
    low, high, points = p.grid
    return [float(t) for t in np.linspace(high, low, points)]


def load_train(data_dir: Path) -> Train:
    days = list(data_prep.require_processed_days(data_dir, splits.Split.TRAIN))
    frame = offline.features_for(data_dir, days, inject=True).frame
    return Train(frame, report.gaps(frame), days, data_prep.snapshot(data_dir, days))


def _score(data_dir: Path, alarms: pl.DataFrame, t: Train) -> tuple[metrics.Result, str]:
    return report.score(data_dir, alarms, days=t.days, gaps=t.gaps, split=splits.Split.TRAIN)


def fit(data_dir: Path, member: detectors.Congestion, t: Train) -> Fit:
    """Scan the grid from the highest threshold down and stop at the first over the budget."""
    cfg = detectors.load_config()
    scored = member.score(t.frame)
    scanned: dict[float, metrics.Result] = {}
    chosen, fingerprint = None, ""
    for threshold in thresholds(member.p):
        result, fingerprint = _score(data_dir, detectors.alarms(scored, threshold, cfg.alarm), t)
        scanned[threshold] = result
        if result.false_per_day > member.p.max_false_incidents_per_day:
            break
        chosen = threshold
    return Fit(chosen, scanned, fingerprint)


def run(data_dir: Path) -> str:
    """Fit, score champion / member / union on the train schedule, log; returns the Markdown.
    Raises ValueError if there is no champion or no threshold within the budget."""
    cfg = detectors.load_config()
    member = detectors.congestion(cfg)
    champion = tracking.load_package(f"models:/{MODEL}@{ALIAS}").tuned
    t = load_train(data_dir)
    f = fit(data_dir, member, t)
    if f.threshold is None:
        raise ValueError(
            f"congestion: every threshold over {member.p.max_false_incidents_per_day} false "
            "incidents/day on the train schedule; nothing logged"
        )
    union = ensemble.union([(champion.detector, champion.threshold), (member, f.threshold)])
    results = {
        "champion": _score(data_dir, tune.tuned_alarms(champion, t.frame)[1], t)[0],
        f"congestion >= {f.threshold:g}": f.scanned[f.threshold],
        "union": _score(data_dir, tune.tuned_alarms(union, t.frame)[1], t)[0],
    }
    snapshot = t.snapshot
    del t  # the train features: not needed to log
    peak = process.check_budget(CANDIDATE, cfg.memory_budget_mib)
    md = render(f, results)
    with tracking.start_run(tune.EXPERIMENT, run_name=CANDIDATE):
        mlflow.set_tags(
            {
                **tracking.validation_tags(snapshot),
                "role": ROLE,
                "candidate": CANDIDATE,
                "split": str(splits.Split.TRAIN),
                "fault_schedule_fingerprint": f.fault_schedule,
            }
        )
        mlflow.log_param("features", features.load_config().model_dump_json())
        tracking.log_detector(
            member,
            params={},
            metrics={
                **report.mlflow_metrics(results["union"]),
                "member_false_incidents_per_day": f.scanned[f.threshold].false_per_day,
                "peak_rss_mib": peak,
            },
            threshold=f.threshold,
        )
        mlflow.log_text(md, "congestion.md")
    return md


def render(f: Fit, results: dict[str, metrics.Result]) -> str:
    scan = "\n".join(
        f"| {t:g} | {r.false_per_day:.2f} | {r.overall.detected}/{r.overall.observable} |"
        for t, r in f.scanned.items()
    )
    return (
        "# Congestion member, train schedule (SYNTHETIC faults; optimistic for the champion)\n\n"
        f"Threshold fit: {f.threshold:g}\n\n"
        "| Threshold | Member false incidents/day | Member faults detected |\n|---:|---:|---:|\n"
        f"{scan}\n\n{report.comparison_table(results)}\n"
        f"{report.render(results['champion'], title='Champion, by fault type')}\n"
        f"{report.render(results['union'], title='Union, by fault type')}"
    )


def latest() -> Run:
    """The latest finished congestion member fit. ValueError if none, or fit under another
    `features.yaml` (`tune.require_current`)."""
    runs = mlflow.search_runs(
        experiment_names=[tune.EXPERIMENT],
        filter_string=f"tags.role = '{ROLE}' and tags.candidate = '{CANDIDATE}' "
        "and attributes.status = 'FINISHED'",
        order_by=["attributes.start_time DESC"],
        max_results=1,
        output_format="list",
    )
    if not runs:
        raise ValueError(f"{CANDIDATE}: no member fit; run `make congestion`")
    tune.require_current(runs[0])
    return runs[0]


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawTextHelpFormatter)
    ap.add_argument("--data-dir", type=Path, default=Path("data"))
    args = ap.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
    try:
        sys.stdout.write(run(args.data_dir))
    except cli.RUN_ERRORS as exc:
        log.error("%s", exc)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
