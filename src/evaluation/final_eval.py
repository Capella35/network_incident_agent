"""Milestone 6 final evaluation: the Definition of done bars on one split, one MLflow run.

    python -m evaluation.final_eval --split validation|test [--final-eval] [--rerun REASON]
    make final-eval ARGS="--split validation"

One pass over the split, through each milestone report's own scoring; nothing is fitted or tuned
here. The champion detector (`detector@champion`) and the z-score baseline (the latest feasible
tuning study) score the split's features with its SYNTHETIC faults (`report.score`). The
champion's alarms are correlated once (`labels.correlated`, graded by `correlation_report.measure`)
and the same incidents labeled by `classifier@champion` and the signature-only baseline, on the
split's own SYNTHETIC field-report templates. The agent bar is measured by `make agent-eval`.

Rule 7: the test split needs `--final-eval` and a clean git tree (its numbers trace to a commit),
and runs once: a second test run is refused (exit 2) unless `--rerun "<reason>"`, which is logged
as a tag and must be recorded in DECISIONS.md. On validation it reproduces the milestone reports.
"""

from __future__ import annotations

import argparse
import logging
import sys
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import date
from pathlib import Path

import mlflow
import polars as pl
from mlflow import MlflowClient
from mlflow.entities import Run, ViewType
from mlflow.entities.model_registry import ModelVersion

from common import process, splits
from evaluation import (
    classification_report,
    correlation_report,
    labels,
    metrics,
    report,
    validation_report,
)
from evaluation.correlation_report import CorrelationResult
from models import cli, detectors, tracking, tune
from producer import data_prep, injector

log = logging.getLogger("evaluation.final_eval")

EXPERIMENT = "final-evaluation"
ROLE = "final-eval"
# The Definition of done bars (specs/00-overview.md); the false-incident cap is tune.yaml's.
DETECTION_RATE = 0.90
MEDIAN_DELAY_INTERVALS = 2
ROOT_FIRST_RATE = 0.80
MISLABEL_RATE = 0.10


def require_committed(code: str) -> None:
    """cli.RefusedError unless `code` (`tracking.code_version`) is a clean commit."""
    if code == "unknown" or code.endswith("+dirty"):
        raise cli.RefusedError(f"code {code}: commit first, the numbers must trace to a commit")


def require_allowed(
    split: splits.Split, *, final_eval: bool, code: str, earlier: int, rerun: str | None
) -> None:
    """cli.RefusedError unless `split` may be scored now: the test weeks only with `final_eval`,
    from a clean commit (`code`, `tracking.code_version`), and once (`earlier` test runs) unless
    `rerun` gives the reason."""
    if split is not splits.Split.TEST:
        return
    if not final_eval:
        raise cli.RefusedError("the test weeks are scored only with --final-eval (Rule 7)")
    require_committed(code)
    if earlier and not rerun:
        raise cli.RefusedError(
            f"the test weeks were already scored ({earlier} earlier run(s)); a rerun "
            'needs --rerun "<reason>", recorded in DECISIONS.md (Rule 7)'
        )


def earlier_runs(split: splits.Split, *, experiment: str = EXPERIMENT, role: str = ROLE) -> int:
    """`role`'s runs of `split` in `experiment`, failed and deleted ones included: an attempt
    that read the test weeks counts, whatever became of its run."""
    runs = mlflow.search_runs(
        experiment_names=[experiment],
        filter_string=f"tags.split = '{split}' and tags.role = '{role}'",
        run_view_type=ViewType.ALL,
        output_format="list",
    )
    return len(runs)


@contextmanager
def once(
    split: splits.Split, *, experiment: str, role: str, final_eval: bool, rerun: str | None
) -> Iterator[str]:
    """Rule 7 for one scored run: `require_allowed`, then the MLflow run, opened and tagged
    (role, split, code, rerun reason) before the split is read, so a failed attempt is counted
    by `earlier_runs` too. Yields the code version."""
    code = tracking.code_version()
    earlier = earlier_runs(split, experiment=experiment, role=role)
    require_allowed(split, final_eval=final_eval, code=code, earlier=earlier, rerun=rerun)
    with tracking.start_run(experiment, run_name=f"{role}-{split}"):
        tags = {"role": role, "split": str(split), "code_version": code}
        mlflow.set_tags({**tags, **({"rerun_reason": rerun} if rerun else {})})
        yield code


@dataclass(frozen=True)
class Detection:
    scoring: labels.Scoring  # the champion's alarms
    champion: metrics.Result
    baseline: metrics.Result


def detect(
    data_dir: Path, split: splits.Split, days: list[date], baseline: Run, *, final_eval: bool
) -> Detection:
    """The champion and `baseline` on `split`'s `days` (SYNTHETIC faults), from one feature
    frame. Raises ValueError for a champion packaged with other features."""
    scoring, frame = labels.champion_features(data_dir, days, final_eval=final_eval)
    _, base = tune.tuned_alarms(tracking.load_tuned(baseline.info.run_id), frame)
    gaps = report.gaps(frame)
    del frame  # every day's features: only the alarms and gaps are needed from here on
    result, _ = report.score(data_dir, scoring.alarms, days=days, gaps=gaps, split=split)
    base_result, _ = report.score(data_dir, base, days=days, gaps=gaps, split=split)
    return Detection(scoring, result, base_result)


@dataclass(frozen=True)
class Bar:
    name: str
    measured: str
    met: bool | None  # None: reported, no bar


def bars(scored: Scored) -> list[Bar]:
    """Every Definition of done bar this run measures, next to its number."""
    d, corr = scored.detection, scored.correlation
    s, cap = d.champion.overall, tune.load_config().max_false_incidents_per_day
    rate, delay = s.detection_rate, s.delay.value
    root = corr.overall.rates()["root_first_rate"]
    wrong = scored.classifier.mislabels.overall
    base = d.baseline.overall
    return [
        Bar(
            f"Faults detected >= {DETECTION_RATE:.0%}",
            f"{s.detected}/{s.observable} ({report.pct(rate)})",
            rate is not None and rate >= DETECTION_RATE,
        ),
        Bar(
            f"KM median delay <= {MEDIAN_DELAY_INTERVALS} intervals",
            f"{report.num(delay)} [{report.num(s.delay.low)}, {report.num(s.delay.high)}]",
            delay is not None and delay <= MEDIAN_DELAY_INTERVALS,
        ),
        Bar(
            f"False incidents/day <= {cap:g} (correlator incidents)",
            f"{corr.false_per_day:.2f} ({corr.false_incidents} in {len(corr.days)} days)",
            corr.false_per_day <= cap,
        ),
        Bar(
            f"False incidents/day <= {cap:g} (M2 grouping, as recorded on validation)",
            f"{d.champion.false_per_day:.2f}",
            d.champion.false_per_day <= cap,
        ),
        Bar(
            f"Root #1 >= {ROOT_FIRST_RATE:.0%} of multi-cell incidents",
            f"{corr.overall.root_first}/{corr.overall.multi_cell} ({report.pct(root)})",
            root is not None and root >= ROOT_FIRST_RATE,
        ),
        Bar("Compression (alarms per incident)", report.num(corr.compression), None),
        Bar(
            f"Mislabel rate <= {MISLABEL_RATE:.0%}",
            wrong.text(),
            wrong.rate is not None and wrong.rate <= MISLABEL_RATE,
        ),
        Bar(
            "Champion vs z-score baseline (faults detected)",
            f"{s.detected} vs {base.detected} of {s.observable}",
            None,
        ),
    ]


def bar_table(rows: list[Bar]) -> list[str]:
    met = {True: "yes", False: "**no**", None: "reported"}
    return [
        "| Bar | Measured | Met |",
        "|---|---|---|",
        *(f"| {b.name} | {b.measured} | {met[b.met]} |" for b in rows),
    ]


@dataclass(frozen=True)
class Scored:
    """Everything one final evaluation measured."""

    split: splits.Split
    detection: Detection
    correlation: CorrelationResult
    incidents: pl.DataFrame  # labeled (`labels.incident_frame`)
    classifier: classification_report.Scored
    signature: classification_report.Scored  # the signature-only baseline


def render(s: Scored, provenance: dict[str, str]) -> str:
    """The report: provenance, the bars, then each milestone report's tables."""
    d = s.detection
    results = {
        f"{tracking.MODEL} v{d.scoring.version} (champion)": d.champion,
        f"{validation_report.BASELINE} (baseline)": d.baseline,
    }
    parts = [
        f"# Final evaluation: {s.split} weeks",
        "",
        *(f"- {k}: {v}" for k, v in provenance.items()),
        "",
        "## Definition of done bars (the agent's: `make agent-eval`)",
        "",
        *bar_table(bars(s)),
        "",
        "## Detection: champion vs z-score baseline",
        "",
        report.comparison_table(results),
        *(report.render(r, title=f"Detection per fault type: {n}") for n, r in results.items()),
        correlation_report.render(
            s.correlation,
            {},
            m2_false_per_day=d.champion.false_per_day,
            title=f"# Correlation: incidents and root ranking ({s.split})",
        ),
        classification_report.render(
            s.classifier,
            s.signature,
            s.incidents,
            {},
            title=f"# Classification: classifier vs signature-only baseline ({s.split})",
        ),
    ]
    return "\n".join(parts)


@dataclass(frozen=True)
class Models:
    """What is evaluated, checked current before any data is read."""

    baseline: Run  # the z-score tuning study
    classifier: ModelVersion
    correlator_version: str  # the correlator `classifier` was scored with (current)


def current_models(data_dir: Path) -> Models:
    """The baseline study and `classifier@champion`. Raises ValueError if either is missing or
    stale (tuned or scored on other features, data, detector or correlator)."""
    baseline = tune.current_study(validation_report.BASELINE)
    client = MlflowClient()
    champion = classification_report.classifier_champion(client)
    tags = classification_report.require_current(data_dir, client, champion)
    return Models(baseline, champion, tags["correlator_version"])


def score(data_dir: Path, split: splits.Split, m: Models, *, final_eval: bool) -> Scored:
    """Detect, correlate and label `split`'s days (module docstring)."""
    days = list(data_prep.require_processed_days(data_dir, split))
    d = detect(data_dir, split, days, m.baseline, final_eval=final_eval)
    c = labels.correlated(data_dir, split, days, d.scoring, final_eval=final_eval)
    correlation = correlation_report.measure(c.incidents, c.truth.faults, days=days)
    frame = labels.incident_frame(c.incidents, c.context, c.truth.faults)
    classifier, signature, _ = classification_report.scored(MlflowClient(), m.classifier, frame)
    return Scored(split, d, correlation, frame, classifier, signature)


def tags_of(data_dir: Path, s: Scored, m: Models) -> dict[str, str]:
    """Provenance: data snapshot, fault schedule, seeds, model versions, code."""
    days = [
        day
        for split in dict.fromkeys((splits.Split.TRAIN, splits.Split.VALIDATION, s.split))
        for day in data_prep.require_processed_days(data_dir, split)
    ]
    return {
        "role": ROLE,
        "split": str(s.split),
        "synthetic_faults": "yes",
        "data_snapshot": data_prep.snapshot(data_dir, days),
        "fault_schedule_fingerprint": str(s.detection.scoring.fault_schedule),
        "injector_seed": str(injector.load_config().seeds[s.split]),
        "detector_seed": str(detectors.load_config().seed),
        "detector_version": s.detection.scoring.version,
        "baseline_study": m.baseline.info.run_id,
        "correlator_version": m.correlator_version,
        "classifier_version": str(m.classifier.version),
        "code_version": tracking.code_version(),
    }


def provenance(tags: dict[str, str], rerun: str | None) -> dict[str, str]:
    """The report's provenance lines (`tags_of`)."""
    note = {
        str(splits.Split.VALIDATION): "tuning used these days: optimistic",
        str(splits.Split.TEST): "touched once, for the final numbers (Rule 7)",
    }
    out = {
        "Split": f"{tags['split']} ({note[tags['split']]})",
        "Faults and field reports": "SYNTHETIC (injector seed "
        f"{tags['injector_seed']}, schedule {tags['fault_schedule_fingerprint'][:8]}; "
        f"the {tags['split']} report templates); topology SYNTHETIC, KPIs partly MODELED",
        "Detector": f"{tracking.MODEL} v{tags['detector_version']} (seed {tags['detector_seed']})",
        "Baseline": f"{validation_report.BASELINE} tuning study {tags['baseline_study']}",
        "Correlator": tags["correlator_version"],
        "Classifier": f"{tracking.CLASSIFIER} v{tags['classifier_version']}",
        "Data snapshot": tags["data_snapshot"][:12],
        "Code": tags["code_version"],
    }
    if rerun:
        out["Rerun"] = rerun
    return out


def metrics_of(s: Scored) -> dict[str, float]:
    """Every number of the run: the champion's detection unprefixed (as the M2 report), then
    `baseline.*`, `correlation.*`, `classification.*`, `classification_baseline.*`."""

    def prefixed(prefix: str, m: dict[str, float]) -> dict[str, float]:
        return {f"{prefix}.{k}": v for k, v in m.items()}

    return {
        **report.mlflow_metrics(s.detection.champion),
        **prefixed("baseline", report.mlflow_metrics(s.detection.baseline)),
        **correlation_report.mlflow_metrics(s.correlation),  # already `correlation.*`
        **prefixed("classification", classification_report.metrics_of(s.classifier)),
        **prefixed("classification_baseline", classification_report.metrics_of(s.signature)),
    }


def run(
    data_dir: Path, split: splits.Split, *, final_eval: bool = False, rerun: str | None = None
) -> str:
    """Check, score, log one MLflow run in `EXPERIMENT` (`once`); returns the report. Raises
    cli.RefusedError (`require_allowed`), ValueError for stale models, as the reports otherwise."""
    m = current_models(data_dir)  # no data read: a stale model is not a test-week attempt
    with once(split, experiment=EXPERIMENT, role=ROLE, final_eval=final_eval, rerun=rerun):
        s = score(data_dir, split, m, final_eval=final_eval)
        tags = tags_of(data_dir, s, m)
        md = render(s, provenance(tags, rerun))
        peak = process.check_budget(ROLE, detectors.load_config().memory_budget_mib)
        mlflow.set_tags(tags)
        mlflow.log_metrics({**metrics_of(s), "peak_rss_mib": peak})
        mlflow.log_text(md, "report.md")
        mlflow.log_text(report.outcomes_csv(s.detection.champion), "champion_fault_outcomes.csv")
        mlflow.log_text(report.outcomes_csv(s.detection.baseline), "baseline_fault_outcomes.csv")
        mlflow.log_text(correlation_report.misranks_csv(s.correlation), "misranks.csv")
        mlflow.log_text(
            classification_report.incidents_csv(s.incidents, s.classifier, s.signature),
            "incidents.csv",
        )
    return md


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawTextHelpFormatter)
    ap.add_argument("--split", type=splits.Split, choices=splits.EVALUATED, required=True)
    ap.add_argument("--final-eval", action="store_true", help="allow the test weeks (Rule 7)")
    ap.add_argument("--rerun", metavar="REASON", help="score the test weeks again, with a reason")
    ap.add_argument("--data-dir", type=Path, default=Path("data"))
    args = ap.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
    try:
        md = run(args.data_dir, args.split, final_eval=args.final_eval, rerun=args.rerun)
    except cli.RefusedError as exc:
        log.error("refused: %s", exc)
        return cli.REFUSED
    except cli.RUN_ERRORS as exc:
        log.error("%s", exc)
        return 1
    sys.stdout.write(md)
    return 0


if __name__ == "__main__":
    sys.exit(main())
