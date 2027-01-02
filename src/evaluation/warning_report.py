"""Which fixed rule knows when the pipeline is wrong? (milestone 19, step 2; no LLM call.)

    make warning-rules

Every rule of `evaluation.warning_rules`, and low confidence (D), on the incidents of the
development schedules (`many_schedules.DEVELOPMENT`; current correlator, `classifier@champion`),
against the one definition of a wrong incident and the limits fixed before any rule was measured.
D's cut is the confidence at or under which as many incidents fall as A marks.

The rules are compared on the schedules the winner is picked on, so its result is inflated: the
headline number is the confirmation on unseen schedules. SYNTHETIC faults, on validation days
the models were tuned on (Rule 7): optimistic.
"""

from __future__ import annotations

import argparse
import logging
import sys
import tempfile
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path

import mlflow
import numpy as np
from mlflow import MlflowClient

from classification import columns
from common import alarms, splits
from correlation.config import load_settings
from correlation.pipeline import correlate
from evaluation import (
    classification_report,
    correlation_report,
    ground_truth,
    labels,
    metrics,
    warning_rules,
)
from evaluation import many_schedules as ms
from evaluation.mesh_bars import Bar, bar_table
from models import cli, tracking
from producer import data_prep, injector

log = logging.getLogger("evaluation.warning_report")

ROLE = "warning-rules-development"
NO_SIGNATURE, *_ = warning_rules.RULES
LOW_CONFIDENCE = "D, low confidence"

# The limits, fixed 2027-01-01 before any rule was measured, and the baseline they stand beside
# (wrong, graded incidents of the development schedules): a run that does not reproduce it
# measures another pipeline, so it reports no rule.
MAX_MARKED, MIN_RIGHT, MIN_CAUGHT = 0.30, 0.50, 0.50
BASELINE = (1878, 8593)
TIE = 0.01  # rules that catch this close to the most: the earlier letter goes on

_DRAWS = 10_000


@dataclass(frozen=True)
class Incident:
    """One graded incident of a schedule."""

    errors: warning_rules.Errors
    truth: str  # its SYNTHETIC fault's type, or `no_fault`
    confidence: float
    rules: frozenset[str]  # those of `warning_rules.RULES` that mark it


def measure(loaded: ms.Loaded, seed: int) -> list[Incident]:
    """`seed`'s incidents, correlated and labeled as the job's candidate arm; unclear ones are
    left out."""
    job, split = loaded.job, splits.Split.VALIDATION
    days = list(data_prep.require_processed_days(job.data_dir, split))
    with injector.validation_seed(seed):
        truth = ground_truth.built(job.data_dir, split)
        scoring, _ = labels.scoring_of(loaded.detector, job.data_dir, days)
        messages, context = labels.alarms_in_context(job.data_dir, split, days, scoring, truth)
    found = correlate(messages, context.inputs, until=correlation_report.last_interval(days))
    features = labels.incident_frame(found, context, truth.faults)
    predicted = loaded.classifiers[job.candidate.classifier].predict(features)
    label = {r[columns.KEY]: r for r in predicted.iter_rows(named=True)}
    out = []
    for c in found:
        mine = label[c.incident.incident_id]
        stored = {  # as the correlator stores it
            "root_candidates": [r.as_json() for r in c.ranking.candidates],
            "constraint_violations": c.ranking.violations,
            "fault_category": mine[columns.CATEGORY],
            "label_violations": mine[columns.VIOLATIONS],
        }
        grade = metrics.grade(c.incident, truth.faults)
        errors, true_label = warning_rules.errors(stored, grade), labels.label_of(grade)
        if errors is not None and true_label is not None:
            rules = frozenset(n for n, rule in warning_rules.RULES.items() if rule(stored))
            out.append(Incident(errors, true_label, mine[columns.CONFIDENCE], rules))
    return out


Marks = Callable[[Incident], bool]  # does a rule mark it?


# --- The rules' rates ------------------------------------------------------------------------


@dataclass(frozen=True)
class Rate:
    value: float
    low: float  # its 95% interval over schedules drawn with replacement
    high: float

    def text(self) -> str:
        return f"{self.value:.1%} [{self.low:.1%}, {self.high:.1%}]"

    def times(self) -> str:
        return f"{self.value:.2f} [{self.low:.2f}, {self.high:.2f}]"


@dataclass(frozen=True)
class RuleResult:
    marked: Rate  # of all incidents
    right: Rate  # wrong incidents, of those marked
    unmarked_wrong: Rate  # wrong incidents, of those not marked
    caught: Rate  # marked, of the wrong incidents
    lift: Rate  # `right` / the baseline
    ratio: Rate  # `right` / `unmarked_wrong`

    def bars(self) -> list[Bar]:
        """The limits, each at the interval's cautious end."""
        marked, right, caught = self.marked, self.right, self.caught
        return [
            Bar("Marks", f"<= {MAX_MARKED:.0%}", marked.text(), marked.high <= MAX_MARKED),
            Bar("Marked are wrong", f">= {MIN_RIGHT:.0%}", right.text(), right.low >= MIN_RIGHT),
            Bar(
                "Wrong are marked", f">= {MIN_CAUGHT:.0%}", caught.text(), caught.low >= MIN_CAUGHT
            ),
        ]

    @property
    def passes(self) -> bool:
        return all(b.met for b in self.bars())


def result(
    schedules: Sequence[Sequence[Incident]], marks: Callable[[Incident], bool]
) -> RuleResult:
    """The rates of the rule `marks`, pooled over the schedules."""
    table = np.array(
        [
            [
                len(s),
                sum(i.errors.wrong for i in s),
                sum(marks(i) for i in s),
                sum(i.errors.wrong and marks(i) for i in s),
            ]
            for s in schedules
        ],
        dtype=float,
    )
    draws = np.random.default_rng(0).integers(len(table), size=(_DRAWS, len(table)))
    resampled = table[draws].sum(axis=1).T

    def rate(of: Callable[[np.ndarray], np.ndarray]) -> Rate:
        return Rate(float(of(table.sum(axis=0))), *ms.interval(of(resampled)))

    # Columns: n incidents, w wrong, m marked, b both.
    return RuleResult(
        marked=rate(lambda t: t[2] / t[0]),
        right=rate(lambda t: t[3] / t[2]),
        unmarked_wrong=rate(lambda t: (t[1] - t[3]) / (t[0] - t[2])),
        caught=rate(lambda t: t[3] / t[1]),
        lift=rate(lambda t: (t[3] / t[2]) / (t[1] / t[0])),
        ratio=rate(lambda t: (t[3] / t[2]) / ((t[1] - t[3]) / (t[0] - t[2]))),
    )


def confidence_cut(incidents: Sequence[Incident]) -> float:
    """D's cut: as many incidents at or under it as `NO_SIGNATURE` marks (more if tied)."""
    marked = sum(NO_SIGNATURE in i.rules for i in incidents)
    if not marked:
        raise ValueError(f"{NO_SIGNATURE} marks nothing: no share to cut the confidence at")
    return sorted(i.confidence for i in incidents)[marked - 1]


def rules(cut: float) -> dict[str, Callable[[Incident], bool]]:
    """Every rule by name, `LOW_CONFIDENCE` with its `cut`."""

    def stored(name: str) -> Callable[[Incident], bool]:
        return lambda i: name in i.rules

    return {n: stored(n) for n in warning_rules.RULES} | {
        LOW_CONFIDENCE: lambda i: i.confidence <= cut
    }


def chosen(results: Mapping[str, RuleResult]) -> str | None:
    """The passing rule that catches the most wrong incidents, the earlier one within `TIE`."""
    caught = {n: r.caught.value for n, r in results.items() if r.passes}
    return next((n for n in caught if caught[n] >= max(caught.values()) - TIE), None)


# --- Report and run --------------------------------------------------------------------------

_KINDS: dict[str, Callable[[warning_rules.Errors], bool]] = {
    "root wrong": lambda e: e.root,
    "label wrong": lambda e: e.label,
    "false incident": lambda e: e.false_incident,
    "root and label wrong": lambda e: e.root and e.label,
}


def _share(n: int, of: int) -> str:
    return f"{n}/{of} ({n / of:.1%})" if of else "0/0"


def render(
    schedules: Sequence[Sequence[Incident]], cut: float, provenance: Mapping[str, str]
) -> str:
    everything = [i for s in schedules for i in s]
    marks = rules(cut)
    results = {n: result(schedules, rule) for n, rule in marks.items()}
    wrong = sum(i.errors.wrong for i in everything)
    header = f"| | Incidents | {' | '.join(marks)} |"
    line = "|---|---:|" + "---:|" * len(marks)

    def row(name: str, some: Sequence[Incident]) -> str:
        cells = (_share(sum(map(rule, some)), len(some)) for rule in marks.values())
        return f"| {name} | {len(some)} | {' | '.join(cells)} |"

    lines = [
        "# Which fixed rule knows when the pipeline is wrong? (development, used to choose)",
        "",
        *(f"- {k}: {v}" for k, v in provenance.items()),
        f"- D's confidence cut: {cut!r}",
        "",
        f"Baseline: {_share(wrong, len(everything))} incidents wrong (root, label or both). "
        "SYNTHETIC faults. The best of several rules on these schedules looks better than it is: "
        "only the confirmation on unseen schedules is quoted.",
        "",
        "| Rule | Marked | Marked, wrong | Not marked, wrong | Wrong, marked "
        "| Lift over the baseline | Marked / not marked | Passes |",
        "|---|---:|---:|---:|---:|---:|---:|---|",
        *(
            f"| {n} | {r.marked.text()} | {r.right.text()} | {r.unmarked_wrong.text()} "
            f"| {r.caught.text()} | {r.lift.times()} | {r.ratio.times()} "
            f"| {'yes' if r.passes else 'no'} |"
            for n, r in results.items()
        ),
    ]
    for n, r in results.items():
        lines += ["", f"## {n}: the limits", "", *bar_table(r.bars())]
    lines += ["", f"**Goes on to the confirmation:** {chosen(results) or 'none'}.", ""]
    lines += ["## Marked, by kind of error (reported, no limit)", "", header, line]
    lines += [row(n, [i for i in everything if of(i.errors)]) for n, of in _KINDS.items()]
    for title, is_wrong in (("wrong", True), ("right", False)):
        mine = [i for i in everything if i.errors.wrong is is_wrong]
        lines += ["", f"## Marked among the {title} incidents, by true fault", "", header, line]
        lines += [
            row(t, [i for i in mine if i.truth == t]) for t in sorted({i.truth for i in mine})
        ]
    return "\n".join(lines) + "\n"


def require_baseline(incidents: Sequence[Incident]) -> None:
    """ValueError unless the incidents are those the limits were set beside (`BASELINE`)."""
    now = sum(i.errors.wrong for i in incidents), len(incidents)
    if now != BASELINE:
        raise ValueError(f"baseline {now} wrong, graded; the limits stand beside {BASELINE}")


def run(data_dir: Path, *, workers: int = ms.WORKERS) -> str:
    """Measure the rules on the development schedules and log one MLflow run; returns the
    report. ValueError as `require_baseline`, before any rule is reported."""
    champion = classification_report.classifier_champion(MlflowClient())
    arm = ms.Arm(load_settings(), str(champion.version))
    with tempfile.TemporaryDirectory() as cache:
        job = ms.Job(data_dir, Path(cache), baseline=arm, candidate=arm)
        schedules, peak = ms.over_seeds(job, ms.DEVELOPMENT, workers, measure)
    everything = [i for s in schedules for i in s]
    require_baseline(everything)
    cut, code = confidence_cut(everything), tracking.code_version()
    seeds = f"{ms.DEVELOPMENT[0]}-{ms.DEVELOPMENT[-1]}"
    provenance = {
        "Schedules": f"development, {len(schedules)} (seeds {seeds})",
        "Detector": alarms.model_version(tracking.MODEL, ms.DETECTOR),
        "Correlator and classifier": arm.version,
        "Code": code,
    }
    md = render(schedules, cut, provenance)
    with tracking.start_run(ms.EXPERIMENT, run_name=ROLE) as logged:
        days = data_prep.require_processed_days(data_dir, splits.Split.VALIDATION)
        snapshot = data_prep.snapshot(data_dir, days)
        mlflow.set_tags(
            {**tracking.validation_tags(snapshot), "role": ROLE, "pipeline": arm.version}
        )
        mlflow.log_param("confidence_cut", cut)
        mlflow.log_metric("peak_rss_mib", peak)
        mlflow.log_text(md, "report.md")
        log.info("MLflow run %s", logged.info.run_id)
    return md


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawTextHelpFormatter)
    ap.add_argument("--data-dir", type=Path, default=Path("data"))
    ap.add_argument("--workers", type=int, default=ms.WORKERS, help="processes (each ~1 GiB)")
    args = ap.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
    try:
        sys.stdout.write(run(args.data_dir, workers=args.workers))
    except cli.RUN_ERRORS as exc:
        log.error("%s", exc)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
