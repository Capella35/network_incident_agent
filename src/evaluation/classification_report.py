"""Milestone 4 classification report: `classifier@champion` vs the signature-only baseline on the
validation weeks (milestone 4, step 8; specs/05-classification.md, specs/09-evals.md).

    python -m evaluation.classification_report [--data-dir data]
    make classification-report

Nothing is fitted or tuned here. The classifier is the registered champion, loaded by version
(`correlation.service.load_labeler`, as the streaming correlator loads it); the baseline is the
top candidate's signature (`classification.model.signature_baseline`). Both label the validation
weeks' incidents (`evaluation.labels.labeled`: the champion detector and the correlator offline,
SYNTHETIC faults and field reports), which carry the validation report templates the classifier
was never fitted on (it was fitted on the training weeks' templates, but tuned on these weeks).
Refused unless the champion was scored where these incidents come from (`classify.scored_on`)
and both mislabel counts equal the ones its gate recorded.

Milestone 11 (B-variant): also the classifier with the constraint fallback
(`classification.model.constraint_fallback`, the label the streaming correlator stores): its
mislabels per category beside the classifier's alone, and how many incidents fell back. The
gate check and the confusion matrices stay on the classifier alone.

Reported for both: mislabel rate overall and per true category (`labels.mislabels`, the only
mislabel scoring), constraint-violation rate (share of incidents whose label breaks a domain
constraint, `classification.model.violations`), and the confusion matrix (true x predicted
category). One run in the MLflow experiment `detector-evaluation` (role `ROLE`): metrics,
`report.md` and `incidents.csv` (one row per incident). Validation days only (Rule 7); tuning and
reporting share them, so the numbers are optimistic until the test weeks at M6.
"""

from __future__ import annotations

import argparse
import logging
import sys
import tempfile
from collections import Counter
from dataclasses import dataclass
from pathlib import Path

import mlflow
import polars as pl
from mlflow import MlflowClient
from mlflow.entities.model_registry import ModelVersion

from classification import columns, model
from common import process, splits
from common.domain import load_domain
from correlation.service import load_labeler
from evaluation import ground_truth, labels, m11_bars, report
from models import classify, cli, detectors, tracking
from producer import injector

log = logging.getLogger("evaluation.classification_report")

ROLE = "classification-report"


@dataclass(frozen=True)
class Scored:
    """One labeler's labels (`model.OUTPUT`) for the validation incidents, and their mislabels."""

    predicted: pl.DataFrame
    mislabels: labels.Mislabels
    violations: labels.Rate  # incidents whose label breaks a constraint, of all incidents

    @classmethod
    def of(cls, labeled: pl.DataFrame, predicted: pl.DataFrame) -> Scored:
        broken = int((predicted[columns.VIOLATIONS].list.len() > 0).sum())
        return cls(
            predicted,
            labels.mislabels(labeled, predicted),
            labels.Rate(broken, predicted.height),
        )


def confusion(labeled: pl.DataFrame, predicted: pl.DataFrame) -> Counter[tuple[str, str]]:
    """Incident counts by (true category, predicted category). Raises ValueError for a category
    the domain does not know (it would drop out of the matrix)."""
    joined = labeled.select(columns.KEY, labels.LABEL).join(
        predicted.select(columns.KEY, columns.CATEGORY), on=columns.KEY
    )
    counts = Counter(joined.select(labels.LABEL, columns.CATEGORY).iter_rows())
    known = load_domain().faults
    if unknown := {c for pair in counts for c in pair if c not in known}:
        raise ValueError(f"categories outside the domain model: {sorted(map(str, unknown))}")
    return counts


def confusion_table(counts: Counter[tuple[str, str]]) -> list[str]:
    """Markdown lines: one row per true category, one column per predicted one (every fault type,
    "nothing wrong" included); the diagonal is right."""
    faults = list(load_domain().faults)
    return [
        "| True \\ predicted | " + " | ".join(faults) + " |",
        "|---|" + "---:|" * len(faults),
        *(f"| {t} | " + " | ".join(str(counts[t, p]) for p in faults) + " |" for t in faults),
    ]


TITLE = "# Milestone 4 classification report: classifier vs signature-only baseline"


def fallback_table(classifier: Scored, fallback: Scored) -> list[str]:
    """Markdown lines: mislabels per true category and overall, the classifier alone and with
    the constraint fallback, and how many incidents fell back."""
    fell = fallback.predicted.filter(pl.col(columns.LABEL_SOURCE) == columns.FROM_SIGNATURE)
    rows = [
        (c, classifier.mislabels.by_category[c], fallback.mislabels.by_category[c])
        for c in load_domain().faults
    ]
    rows.append(("**overall**", classifier.mislabels.overall, fallback.mislabels.overall))
    return [
        "| True category | Classifier | Classifier with fallback |",
        "|---|---:|---:|",
        *(f"| {name} | {c.text()} | {f.text()} |" for name, c, f in rows),
        "",
        f"Fell back to the signature label: {fell.height} of {fallback.predicted.height} "
        "incidents (the classifier's label broke a domain constraint).",
    ]


def _fallback_parts(classifier: Scored, fallback: Scored) -> list[str]:
    return [
        "## Milestone 11 B-variant: the constraint fallback (the stored label)",
        "",
        *fallback_table(classifier, fallback),
        "",
        *m11_bars.render(
            "Milestone 11 mislabel bars (classifier with fallback)",
            m11_bars.mislabel_bars(fallback.mislabels),
        ),
        "",
    ]


def render(
    classifier: Scored,
    baseline: Scored,
    labeled: pl.DataFrame,
    provenance: dict[str, str],
    *,
    fallback: Scored | None = None,
    title: str = TITLE,
) -> str:
    """The report: provenance, mislabels per true category, the constraint fallback (if given:
    not in the Milestone 6 final evaluation, run before it existed), violation rates, both
    confusion matrices."""
    return "\n".join(
        [
            title,
            "",
            *(f"- {k}: {v}" for k, v in provenance.items()),
            "",
            "## Mislabels / incidents (rate) by true category",
            "",
            *labels.mislabel_table(baseline.mislabels, classifier.mislabels),
            "",
            *m11_bars.render(
                "Milestone 11 mislabel bars (classifier)",
                m11_bars.mislabel_bars(classifier.mislabels),
            ),
            "",
            *([] if fallback is None else _fallback_parts(classifier, fallback)),
            "## Constraint violations (incidents whose label breaks a domain constraint)",
            "",
            f"- Signature baseline: {baseline.violations.text()}",
            f"- Classifier: {classifier.violations.text()}",
            *(
                []
                if fallback is None
                else [f"- Classifier with fallback: {fallback.violations.text()}"]
            ),
            "",
            "## Confusion matrix: classifier",
            "",
            *confusion_table(confusion(labeled, classifier.predicted)),
            "",
            "## Confusion matrix: signature baseline",
            "",
            *confusion_table(confusion(labeled, baseline.predicted)),
            "",
        ]
    )


def incidents_csv(
    labeled: pl.DataFrame, classifier: Scored, baseline: Scored, fallback: Scored | None = None
) -> str:
    """One row per incident: true category, the classifier's label (confidence, violations), the
    baseline's category, and (if given) the label with the fallback and its source."""
    c = classifier.predicted.select(
        columns.KEY,
        columns.CATEGORY,
        columns.CONFIDENCE,
        pl.col(columns.VIOLATIONS).list.join("; "),
    )
    b = baseline.predicted.select(columns.KEY, pl.col(columns.CATEGORY).alias("baseline_category"))
    parts = [c, b]
    if fallback is not None:
        parts.append(
            fallback.predicted.select(
                columns.KEY,
                pl.col(columns.CATEGORY).alias("fallback_category"),
                columns.LABEL_SOURCE,
            )
        )
    rows = labeled.select(columns.KEY, labels.LABEL)
    for part in parts:
        rows = rows.join(part, on=columns.KEY)
    return rows.sort(columns.KEY).write_csv()


def metrics_of(scored: Scored) -> dict[str, float]:
    """`labels.Mislabels.mlflow_metrics` and the violation count and rate (with incidents)."""
    v = scored.violations
    out = {
        **scored.mislabels.mlflow_metrics(),
        **m11_bars.mislabel_metrics(scored.mislabels),
        "violations": float(v.wrong),
    }
    if v.rate is not None:
        out["violation_rate"] = v.rate
    return out


def require_gated(champion: ModelVersion, classifier: Scored, baseline: Scored) -> None:
    """ValueError unless both mislabel counts are the ones the champion's gate recorded."""
    found = {
        classify.MISLABELS: classifier.mislabels.overall.wrong,
        classify.BASELINE_MISLABELS: baseline.mislabels.overall.wrong,
    }
    if differ := {k: v for k, v in found.items() if champion.tags.get(k) != str(v)}:
        raise ValueError(
            f"{tracking.CLASSIFIER} v{champion.version}: mislabels {differ} differ from its "
            "gate's on the same incidents: run `make classify` again"
        )


def classifier_champion(client: MlflowClient) -> ModelVersion:
    """`classifier@champion`. Raises ValueError if there is none."""
    current = tracking.champion(client, tracking.CLASSIFIER)
    if current is None:
        raise ValueError(f"no {tracking.CLASSIFIER}@{tracking.ALIAS}: run `make classify`")
    return current


def _detector_version(client: MlflowClient) -> str:
    """The champion detector's version, whose alarms the incidents come from. Raises ValueError
    if there is none."""
    current = tracking.champion(client, tracking.MODEL)
    if current is None:
        raise ValueError(f"no {tracking.MODEL}@{tracking.ALIAS}: run `make promote`")
    return str(current.version)


def require_current(data_dir: Path, client: MlflowClient, champion: ModelVersion) -> dict[str, str]:
    """The `classify.scored_on` tags of the current data, detector and correlator. Raises
    ValueError unless `champion` was scored there (cheap: no incidents are built)."""
    tags = classify.scored_on(
        data_dir,
        train_schedule=ground_truth.fingerprint(data_dir, splits.Split.TRAIN),
        validation_schedule=ground_truth.tuning_fingerprint(data_dir),
        detector_version=_detector_version(client),
    )
    if not classify.scored_where(champion, tags):  # refused before the costly labeling
        raise ValueError(
            f"{tracking.CLASSIFIER} v{champion.version} was scored on other data, detector, "
            "correlator or features than now: run `make classify` again"
        )
    return tags


@dataclass(frozen=True)
class AllScored:
    """`labeled` incidents scored three ways, and the champion's labeler version."""

    classifier: Scored
    baseline: Scored
    fallback: Scored  # the classifier with the constraint fallback (milestone 11)
    labeler_version: str


def scored(client: MlflowClient, champion: ModelVersion, labeled: pl.DataFrame) -> AllScored:
    """`labeled` incidents scored by `champion`, by the signature-only baseline, and by the
    champion with the constraint fallback (`model.constraint_fallback`)."""
    with tempfile.TemporaryDirectory() as cache:  # a one-off load, no copy worth keeping
        labeler = load_labeler(client, str(champion.version), cache=Path(cache))
        predicted = labeler.classifier.predict(labeled)
    baseline = model.signature_baseline(labeled)
    return AllScored(
        Scored.of(labeled, predicted),
        Scored.of(labeled, baseline),
        Scored.of(labeled, model.constraint_fallback(predicted, baseline)),
        labeler.version,
    )


def run(data_dir: Path) -> str:
    """Label, score, check against the gate, log to MLflow, return the report (module docstring).
    Raises ValueError with no champion or one scored on other data, as `labels.labeled`, or
    `process.OverBudgetError` (R1) before anything is logged."""
    client = MlflowClient()
    champion = classifier_champion(client)
    tags = require_current(data_dir, client, champion)
    validation = labels.labeled(data_dir, splits.Split.VALIDATION)
    labeled_from = (validation.champion_version, validation.fault_schedule)
    read = ground_truth.fingerprint(data_dir, splits.Split.VALIDATION)  # the hold-out's, or tags'
    if labeled_from != (tags["detector_version"], read):
        raise ValueError("the champion detector or the fault schedule changed: run again")
    frame = validation.frame
    s = scored(client, champion, frame)
    classifier, baseline, labeler_version = s.classifier, s.baseline, s.labeler_version
    if read == tags["fault_schedule_fingerprint"]:  # the hold-out's incidents are not the gate's
        require_gated(champion, classifier, baseline)
    md = render(
        classifier,
        baseline,
        frame,
        {
            "Split": f"{report.VALIDATION_SPLIT}, {ground_truth.schedule_name()} schedule "
            f"({frame.height} incidents)",
            "Faults and field reports": "SYNTHETIC; validation report templates, "
            "unseen by the fit (training weeks), seen by the tuning",
            "Classifier": f"{labeler_version} (`{tracking.CLASSIFIER}@{tracking.ALIAS}`), "
            f"study {champion.tags.get('study', 'unknown')}",
            "Detector / correlator": f"{tracking.MODEL} v{tags['detector_version']} / "
            f"{tags['correlator_version']}",
            "Fault schedule": f"validation {read[:8]}, training {tags['train_fault_schedule'][:8]}"
            + (
                ""
                if read == tags["fault_schedule_fingerprint"]
                else f"; classifier tuned on validation {tags['fault_schedule_fingerprint'][:8]}"
            ),
            "Code": f"classifier fitted at {champion.tags.get('code_version', 'unknown')}, "
            f"this report at {tags['code_version']}",
        },
        fallback=s.fallback,
    )
    peak = process.check_budget(ROLE, detectors.load_config().memory_budget_mib)
    with tracking.start_run(report.EXPERIMENT, run_name=ROLE):
        mlflow.set_tags(
            {
                **tags,
                ground_truth.SCHEDULE_TAG: ground_truth.schedule_name(),
                "read_fault_schedule": read,
                "role": ROLE,
                "classifier_version": str(champion.version),
            }
        )
        mlflow.log_metrics(
            {
                **metrics_of(classifier),
                **{f"baseline.{k}": v for k, v in metrics_of(baseline).items()},
                **{f"fallback.{k}": v for k, v in metrics_of(s.fallback).items()},
                "peak_rss_mib": peak,
            }
        )
        mlflow.log_text(md, "report.md")
        mlflow.log_text(incidents_csv(frame, classifier, baseline, s.fallback), "incidents.csv")
    return md


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawTextHelpFormatter)
    ap.add_argument("--data-dir", type=Path, default=Path("data"))
    ap.add_argument("--holdout", action="store_true", help=ground_truth.HOLDOUT_HELP)
    args = ap.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
    try:
        with injector.holdout(args.holdout):
            md = run(args.data_dir)
    except cli.RUN_ERRORS as exc:
        log.error("%s", exc)
        return 1
    sys.stdout.write(md)
    return 0


if __name__ == "__main__":
    sys.exit(main())
