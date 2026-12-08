"""Labeled incident frames for the fault classifier (M4 step 3; specs/05-classification.md).

    python -m evaluation.labels --split train [--data-dir data]
    make labels ARGS="--split validation"

A split's weeks with their SYNTHETIC faults injected go through the pipeline offline, as the
M3 correlation report runs it: the registered champion detector scores them
(`validation_report.champion_scored` / `loaded_champion`), its alarms are correlated
(`correlation.pipeline`), and each incident gets its feature row (`classification.features`,
which never sees ground truth).
Only here is the label joined (Rule 6): the type of the fault the incident is graded against
(`metrics.graded_fault`, the M2 matching rule), or the "nothing wrong" fault type
for a false incident. Training uses the training weeks (the detector and baseline stay fitted
on the clean ones); tuning and the report use the validation weeks. Never the test weeks
(Rule 7). The CLI prints the class counts, and how often false and real incidents get a field
report (report presence alone must not tell them apart). `mislabels` scores predicted categories
against these labels (step 4).
"""

from __future__ import annotations

import argparse
import logging
import sys
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import date
from pathlib import Path

import polars as pl

from classification import columns
from classification import features as incident_features
from common import alarms, process, splits
from common.domain import load_domain
from correlation.group import Incident
from correlation.pipeline import Correlated, correlate
from evaluation import correlation_report, ground_truth, metrics, validation_report
from evaluation.ground_truth import Fault
from models import cli, detectors, tracking, tune
from producer import data_prep
from streaming import features, offline

log = logging.getLogger("evaluation.labels")

LABEL = "fault_type"
SPLITS = (splits.Split.TRAIN, splits.Split.VALIDATION)  # never the test weeks (Rule 7)


@dataclass(frozen=True)
class Labeled:
    split: splits.Split
    frame: pl.DataFrame  # `classification.features.frame` + `LABEL`
    champion_version: str
    fault_schedule: str


def label_of(incident: Incident, faults: Sequence[Fault]) -> str:
    """The graded fault's type, or the domain's `no_fault()` if `incident` matches none."""
    found = metrics.matched_faults(incident, faults)
    if not found:
        return load_domain().no_fault()
    return metrics.graded_fault(incident, found).fault_type


@dataclass(frozen=True)
class Scoring:
    """A champion detector's alarms on some days."""

    version: str
    reference: features.Reference
    alarms: pl.DataFrame  # `detectors.alarms` at the champion's tuned threshold
    fault_schedule: str | None  # the schedule the scored telemetry was injected with


def _champion_alarms(data_dir: Path, split: splits.Split, days: list[date]) -> Scoring:
    """The champion's alarms on `days`. On the validation weeks through
    `validation_report.champion_scored`, which also refuses a champion promoted on other
    validation data; the training weeks were never part of a promotion, so only its features
    are checked (`require_packaged_with`)."""
    if split is splits.Split.VALIDATION:
        with validation_report.champion_scored(data_dir) as champ:
            v = champ.validation
            return Scoring(champ.version, v.reference, champ.alarms, champ.fault_schedule)
    return champion_features(data_dir, days)[0]


def champion_features(
    data_dir: Path, days: list[date], *, final_eval: bool = False
) -> tuple[Scoring, pl.DataFrame]:
    """`detector@champion`'s alarms on `days` (SYNTHETIC faults injected) and the feature frame
    they were scored on. Raises ValueError for a champion packaged with other features."""
    with validation_report.loaded_champion() as champion:
        scored = offline.features_for(data_dir, days, inject=True, final_eval=final_eval)
        validation_report.require_packaged_with(champion, scored.reference)
        _, found = tune.tuned_alarms(champion.package.tuned, scored.frame)
        scoring = Scoring(champion.version, scored.reference, found, scored.fault_schedule)
        return scoring, scored.frame


def labeled(data_dir: Path, split: splits.Split) -> Labeled:
    """`split`'s incidents, their features and labels (module docstring). Raises ValueError as
    `validation_report.champion_scored`, or unless the scored alarms, the evidence and the
    ground truth come from one fault schedule."""
    if split not in SPLITS:
        raise ValueError(f"labels for {split} are not built (Rule 7)")
    days = list(data_prep.require_processed_days(data_dir, split))
    for day in days:
        splits.require(day, split)
    scoring = _champion_alarms(data_dir, split, days)
    c = correlated(data_dir, split, days, scoring)
    frame = incident_frame(c.incidents, c.context, c.truth.faults)
    return Labeled(split, frame, scoring.version, c.truth.fingerprint)


@dataclass(frozen=True)
class Correlation:
    incidents: list[Correlated]
    context: correlation_report.Context
    truth: ground_truth.GroundTruth


def correlated(
    data_dir: Path,
    split: splits.Split,
    days: list[date],
    scoring: Scoring,
    *,
    final_eval: bool = False,
) -> Correlation:
    """`scoring`'s alarms on `split`'s `days` correlated offline, with the days' context and
    ground truth (test days need `final_eval`, Rule 7). Raises ValueError unless the scored
    alarms, the evidence and the ground truth come from one fault schedule."""
    context = correlation_report.context_for(
        data_dir, days, scoring.reference, final_eval=final_eval
    )
    truth = ground_truth.read(data_dir, split)
    if not scoring.fault_schedule == context.fault_schedule == truth.fingerprint:
        raise ValueError(f"the {split} fault schedule changed while scoring: run again")
    messages = correlation_report.messages(
        scoring.alarms,
        run=correlation_report.offline_run(split),
        detector=alarms.model_version(tracking.MODEL, scoring.version),
    )
    until = correlation_report.last_interval(days)
    return Correlation(correlate(messages, context.inputs, until=until), context, truth)


def incident_frame(
    correlated: Sequence[Correlated], context: correlation_report.Context, faults: Sequence[Fault]
) -> pl.DataFrame:
    """The incidents' classifier features (`classification.features.frame`) and their true
    label `LABEL` (`label_of`)."""
    frame = incident_features.frame(correlated, context.inputs, context.field_reports)
    truth = [label_of(c.incident, faults) for c in correlated]
    return frame.with_columns(pl.Series(LABEL, truth, pl.String))


def summary(labeled: Labeled) -> str:
    """Markdown: class counts, and the share of false and of real incidents with a report."""
    frame = labeled.frame.with_columns(
        false=pl.col(LABEL) == load_domain().no_fault(),
        reported=pl.col(columns.N_REPORTS) > 0,
    )
    counts = frame.group_by(LABEL).len().sort(LABEL)
    presence = frame.group_by("false").agg(pl.len(), pl.col("reported").sum()).sort("false")
    lines = [
        f"## Labeled incidents, {labeled.split} weeks (SYNTHETIC faults and reports)",
        "",
        f"Champion `{tracking.MODEL}` v{labeled.champion_version}; fault schedule "
        f"`{labeled.fault_schedule}`; {frame.height} incidents.",
        "",
        "| Label | Incidents |",
        "|---|---:|",
        *(f"| {row[LABEL]} | {row['len']} |" for row in counts.iter_rows(named=True)),
        "",
        "| Incidents | Count | With a report |",
        "|---|---:|---:|",
        *(
            f"| {'false' if row['false'] else 'real'} | {row['len']} | "
            f"{row['reported']} ({row['reported'] / row['len']:.0%}) |"
            for row in presence.iter_rows(named=True)
        ),
    ]
    return "\n".join(lines)


@dataclass(frozen=True)
class Rate:
    wrong: int
    total: int

    @property
    def rate(self) -> float | None:
        return self.wrong / self.total if self.total else None

    def text(self) -> str:
        """`wrong/total (rate)` for a report."""
        if self.rate is None:
            return "n/a (0 incidents)"
        return f"{self.wrong}/{self.total} ({self.rate:.1%})"


@dataclass(frozen=True)
class Mislabels:
    overall: Rate
    by_category: dict[str, Rate]  # by true category: every fault type, `no_fault` included

    def mlflow_metrics(self) -> dict[str, float]:
        """Counts and rates, overall and per true category (rates only where it has incidents)."""
        out = {"incidents": float(self.overall.total), "mislabels": float(self.overall.wrong)}
        if self.overall.rate is not None:
            out["mislabel_rate"] = self.overall.rate
        for c, r in self.by_category.items():
            out[f"incidents_{c}"] = float(r.total)
            if r.rate is not None:
                out[f"mislabel_rate_{c}"] = r.rate
        return out


def mislabel_table(baseline: Mislabels, classifier: Mislabels) -> list[str]:
    """Markdown lines: mislabels / incidents (rate) per true category and overall."""
    return [
        "| True category | Signature baseline | Classifier |",
        "|---|---:|---:|",
        *(
            f"| {c} | {baseline.by_category[c].text()} | {classifier.by_category[c].text()} |"
            for c in load_domain().faults
        ),
        f"| **overall** | {baseline.overall.text()} | {classifier.overall.text()} |",
    ]


def mislabels(labeled: pl.DataFrame, predicted: pl.DataFrame) -> Mislabels:
    """`predicted`'s categories (`classification.model.OUTPUT`) against `labeled`'s `LABEL`: a
    mislabel is another fault category. Raises ValueError unless both hold the same incidents."""
    key = columns.KEY
    if sorted(labeled[key].to_list()) != sorted(predicted[key].to_list()):
        raise ValueError("the predictions are not for the labeled incidents")
    joined = labeled.select(key, LABEL).join(predicted.select(key, columns.CATEGORY), on=key)
    wrong = joined.with_columns(wrong=pl.col(LABEL) != pl.col(columns.CATEGORY))
    counts = {
        label: Rate(int(n_wrong), n)
        for label, n_wrong, n in wrong.group_by(LABEL).agg(pl.col("wrong").sum(), pl.len()).rows()
    }
    by = {c: counts.get(c, Rate(0, 0)) for c in load_domain().faults}
    return Mislabels(Rate(int(wrong["wrong"].sum()), wrong.height), by)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("--split", type=splits.Split, choices=SPLITS, required=True)
    parser.add_argument("--data-dir", type=Path, default=Path("data"))
    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
    try:
        result = labeled(args.data_dir, args.split)
        peak = process.check_budget("labels", detectors.load_config().memory_budget_mib)
    except cli.RUN_ERRORS as exc:
        log.error("%s", exc)
        return 1
    print(summary(result))
    log.info("peak memory %.0f MiB", peak)
    return 0


if __name__ == "__main__":
    sys.exit(main())
