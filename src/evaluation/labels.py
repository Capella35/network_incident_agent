"""Labeled incident frames for the fault classifier (M4 step 3; specs/05-classification.md).

    python -m evaluation.labels --split train [--data-dir data]
    make labels ARGS="--split validation"

A split's weeks with their SYNTHETIC faults injected go through the pipeline offline, as the
M3 correlation report runs it: the registered champion detector scores them
(`validation_report.champion_scored` / `loaded_champion`), its alarms are correlated
(`correlation.pipeline`), and each incident gets its feature row (`classification.features`,
which never sees ground truth).
Only here is the label joined (Rule 6): the type of the fault the incident is graded against
(`metrics.grade`), or the "nothing wrong" fault type for a false incident. An **unclear** incident
(faults of different types fit it equally well) has no true label: it is left out and counted.
Training uses the training weeks (the detector and baseline stay fitted on the clean ones); tuning
and the report use the validation weeks. Never the test weeks (Rule 7). The CLI prints the class
counts, and how often false and real incidents get a field report (report presence alone must not
tell them apart). `mislabels` scores predicted categories against these labels (step 4).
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
from common.domain.signatures import Predicate, load_signatures
from correlation.pipeline import Correlated, correlate
from evaluation import correlation_report, ground_truth, metrics, validation_report
from evaluation.ground_truth import Fault
from models import cli, detectors, tracking, tune
from producer import data_prep, topology
from streaming import features, offline

log = logging.getLogger("evaluation.labels")

LABEL = "fault_type"
# The other real fault types whose root could fail with the same footprint as the true fault's
# (`twins_of`): informational only, never a feature, the gate or a bar.
TWINS = "twin_fault_types"
BY_CELLS = "fault_type_by_cells"  # the label before milestone 15 (`metrics.graded_by_cells`)
SPLITS = (splits.Split.TRAIN, splits.Split.VALIDATION)  # never the test weeks (Rule 7)


@dataclass(frozen=True)
class Labeled:
    split: splits.Split
    frame: pl.DataFrame  # `incident_frame`, without the unclear incidents
    champion_version: str
    fault_schedule: str
    unclear: int = 0  # incidents left out: no true label


def label_of(grade: metrics.Grade) -> str | None:
    """The graded fault's type, the domain's `no_fault()` for a false incident, None if
    unclear."""
    return None if grade.unclear else _type_of(grade.fault)


def _type_of(fault: Fault | None) -> str:
    return load_domain().no_fault() if fault is None else fault.fault_type


# The signatures of a loss of service: a failure with a footprint (twins are only among these).
_LOSS = frozenset({Predicate.CELL_DOWN, Predicate.SITE_CELLS_DOWN, Predicate.SITES_UNREACHABLE})


def twins_of(fault: Fault | None, index: topology.Index) -> list[str]:
    """The other loss-of-service fault types (`_LOSS`) that may be rooted at a failure (a node,
    a link or a compound pair) cutting off exactly the cells `fault`'s failure cuts off,
    sorted: its twins, which the telemetry cannot tell from it (milestone 10: a site's power
    and its only uplink). None for a false incident or a fault that is not a loss of service."""
    loss = sorted(s.fault for s in load_signatures().values() if s.predicate in _LOSS)
    if fault is None or fault.fault_type not in loss:
        return []
    domain = load_domain()
    footprint = index.lost_cells(fault.failed)
    levels = {
        level
        for failed, level in index.failures()
        if frozenset(failed) != fault.failed and index.lost_cells(frozenset(failed)) == footprint
    }
    return [f for f in loss if f != fault.fault_type and levels & set(domain.fault(f).root_levels)]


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
    validation data but for the fault schedule (milestone 10: detector v1 unchanged on the
    mesh's new schedule); the training weeks were never part of a promotion, so only its
    features are checked (`require_packaged_with`)."""
    if split is splits.Split.VALIDATION:
        with validation_report.champion_scored(data_dir, new_schedule=True) as champ:
            v = champ.validation
            return Scoring(champ.version, v.reference, champ.alarms, champ.fault_schedule)
    return champion_features(data_dir, days)[0]


def champion_features(
    data_dir: Path, days: list[date], *, final_eval: bool = False
) -> tuple[Scoring, pl.DataFrame]:
    """`detector@champion`'s alarms on `days` (SYNTHETIC faults injected) and the feature frame
    they were scored on. Raises ValueError for a champion packaged with other features."""
    with validation_report.loaded_champion() as champion:
        return scoring_of(champion, data_dir, days, final_eval=final_eval)


def scoring_of(
    detector: tracking.Champion, data_dir: Path, days: list[date], *, final_eval: bool = False
) -> tuple[Scoring, pl.DataFrame]:
    """`champion_features` for a loaded `detector`, the champion or not."""
    scored = offline.features_for(data_dir, days, inject=True, final_eval=final_eval)
    validation_report.require_packaged_with(detector, scored.reference)
    _, found = tune.tuned_alarms(detector.package.tuned, scored.frame)
    scoring = Scoring(detector.version, scored.reference, found, scored.fault_schedule)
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
    known = frame.drop_nulls(LABEL)
    unclear = frame.height - known.height
    return Labeled(split, known, scoring.version, c.truth.fingerprint, unclear)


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
    truth = ground_truth.read(data_dir, split)
    messages, context = alarms_in_context(
        data_dir, split, days, scoring, truth, final_eval=final_eval
    )
    until = correlation_report.last_interval(days)
    return Correlation(correlate(messages, context.inputs, until=until), context, truth)


def alarms_in_context(
    data_dir: Path,
    split: splits.Split,
    days: list[date],
    scoring: Scoring,
    truth: ground_truth.GroundTruth,
    *,
    final_eval: bool = False,
) -> tuple[list[alarms.AlarmMessage], correlation_report.Context]:
    """`scoring`'s alarms as the correlator reads them, and the days' context. Raises ValueError
    as `correlated`."""
    context = correlation_report.context_for(
        data_dir, days, scoring.reference, final_eval=final_eval
    )
    if not scoring.fault_schedule == context.fault_schedule == truth.fingerprint:
        raise ValueError(f"the {split} fault schedule changed while scoring: run again")
    messages = correlation_report.messages(
        scoring.alarms,
        run=correlation_report.offline_run(split),
        detector=alarms.model_version(tracking.MODEL, scoring.version),
    )
    return messages, context


def incident_frame(
    correlated: Sequence[Correlated], context: correlation_report.Context, faults: Sequence[Fault]
) -> pl.DataFrame:
    """The incidents' classifier features (`classification.features.frame`), their true label
    `LABEL` (`label_of`: null if unclear), its twins `TWINS` (`twins_of`) and the label of the
    earlier rule `BY_CELLS`."""
    frame = incident_features.frame(correlated, context.inputs, context.field_reports)
    grades = [metrics.grade(c.incident, faults) for c in correlated]
    by_cells = [_type_of(metrics.graded_by_cells(c.incident, faults)) for c in correlated]
    return with_truth(
        frame,
        [label_of(g) for g in grades],
        [twins_of(g.fault, context.inputs.index) for g in grades],
    ).with_columns(pl.Series(BY_CELLS, by_cells, pl.String))


def with_truth(
    frame: pl.DataFrame, truth: Sequence[str | None], twins: Sequence[list[str]]
) -> pl.DataFrame:
    """`frame` with each incident's true label (`LABEL`) and its twins (`TWINS`)."""
    return frame.with_columns(
        pl.Series(LABEL, truth, pl.String), pl.Series(TWINS, twins, pl.List(pl.String))
    )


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
        f"`{labeled.fault_schedule}`; {frame.height} incidents, and {labeled.unclear} unclear "
        "(no true label, left out).",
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
    twin: int = 0  # of `wrong`: labeled as a twin of the true fault (`twins_of`)

    @property
    def rate(self) -> float | None:
        return self.wrong / self.total if self.total else None

    def __add__(self, other: Rate) -> Rate:
        return Rate(self.wrong + other.wrong, self.total + other.total, self.twin + other.twin)

    def text(self) -> str:
        """`wrong/total (rate)` for a report."""
        if self.rate is None:
            return "n/a (0 incidents)"
        return f"{self.wrong}/{self.total} ({self.rate:.1%})"

    def excusing_twins(self) -> Rate:
        """The mislabels a twin label does not count toward (informational, never the gate)."""
        return Rate(self.wrong - self.twin, self.total)


@dataclass(frozen=True)
class Mislabels:
    overall: Rate
    by_category: dict[str, Rate]  # by true category: every fault type, `no_fault` included
    unclear: int = 0  # incidents without a true label, in no rate

    def mlflow_metrics(self) -> dict[str, float]:
        """Counts and rates, overall and per true category (rates only where it has incidents)."""
        out = {
            "incidents": float(self.overall.total),
            "mislabels": float(self.overall.wrong),
            "mislabels_twin": float(self.overall.twin),
        }
        if self.overall.rate is not None:
            out["mislabel_rate"] = self.overall.rate
        for c, r in self.by_category.items():
            out[f"incidents_{c}"] = float(r.total)
            if r.rate is not None:
                out[f"mislabel_rate_{c}"] = r.rate
        return out


def mislabel_table(baseline: Mislabels, classifier: Mislabels) -> list[str]:
    """Markdown lines: mislabels / incidents (rate) per true category and overall, then the
    same with a twin label not counted (informational)."""

    def row(name: str, b: Rate, c: Rate) -> str:
        cells = (b.text(), c.text(), b.excusing_twins().text(), c.excusing_twins().text())
        return f"| {name} | {' | '.join(cells)} |"

    return [
        "| True category | Signature baseline | Classifier | Baseline, twin excused | "
        "Classifier, twin excused |",
        "|---|---:|---:|---:|---:|",
        *(row(c, baseline.by_category[c], classifier.by_category[c]) for c in load_domain().faults),
        row("**overall**", baseline.overall, classifier.overall),
        "",
        "*Twin excused* is informational, never the gate or a bar: a label naming a twin of the "
        "true fault (a failure with the same footprint, e.g. a site's power and its only uplink) "
        "is not counted; the telemetry cannot tell twins apart.",
    ]


def mislabels(labeled: pl.DataFrame, predicted: pl.DataFrame, *, truth: str = LABEL) -> Mislabels:
    """`predicted`'s categories (`classification.model.OUTPUT`) against `labeled`'s `truth`
    (`LABEL`, or `BY_CELLS`): a mislabel is another fault category; a null truth is unclear.
    Raises ValueError unless both hold the same incidents."""
    key = columns.KEY
    if sorted(labeled[key].to_list()) != sorted(predicted[key].to_list()):
        raise ValueError("the predictions are not for the labeled incidents")
    known = labeled.select(key, truth, TWINS).drop_nulls(truth)
    joined = known.join(predicted.select(key, columns.CATEGORY), on=key)
    wrong = joined.with_columns(wrong=pl.col(truth) != pl.col(columns.CATEGORY)).with_columns(
        twin=pl.col("wrong") & pl.col(TWINS).list.contains(pl.col(columns.CATEGORY))
    )
    counts = {
        label: Rate(int(n_wrong), n, int(n_twin))
        for label, n_wrong, n_twin, n in wrong.group_by(truth)
        .agg(pl.col("wrong").sum(), pl.col("twin").sum(), pl.len())
        .rows()
    }
    by = {c: counts.get(c, Rate(0, 0)) for c in load_domain().faults}
    overall = Rate(int(wrong["wrong"].sum()), wrong.height, int(wrong["twin"].sum()))
    return Mislabels(overall, by, labeled.height - known.height)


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
