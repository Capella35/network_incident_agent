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
from collections.abc import Callable, Iterable, Mapping, Sequence
from dataclasses import dataclass, replace
from datetime import datetime
from pathlib import Path
from typing import Generic, TypeVar

import mlflow
import numpy as np
from mlflow import MlflowClient

from classification.label import Labeled, Labeler, label
from common import alarms, splits
from correlation.config import load_settings
from correlation.pipeline import correlate
from correlation.rank import Inputs
from evaluation import (
    classification_report,
    correlation_report,
    labels,
    metrics,
    warning_rules,
)
from evaluation import many_schedules as ms
from evaluation.ground_truth import Fault
from evaluation.mesh_bars import Bar, bar_table
from evaluation.warning_rules import NO_SIGNATURE
from models import cli, tracking
from producer import data_prep

log = logging.getLogger("evaluation.warning_report")

T = TypeVar("T")

ROLE = "warning-rules-development"
LOW_CONFIDENCE = "D, low confidence"

# The limits, fixed 2027-01-01 before any rule was measured, and the baseline they stand beside
# (wrong, graded incidents of the development schedules): a run that does not reproduce it
# measures another pipeline, so it reports no rule.
MAX_MARKED, MIN_RIGHT, MIN_CAUGHT = 0.30, 0.50, 0.50
BASELINE = (1878, 8593)
PIPELINE = "correlation/11-0f18ba89, classifier/7"
TIE = 0.01  # rules that catch this close to the most: the earlier letter goes on


@dataclass(frozen=True)
class Incident:
    """One graded incident of a schedule."""

    errors: warning_rules.Errors
    truth: str  # its SYNTHETIC fault's type, or `no_fault`
    confidence: float
    rules: tuple[str, ...]  # those of `warning_rules.RULES` that mark it


@dataclass(frozen=True)
class Offline:
    """One schedule correlated and labeled as the job's candidate arm."""

    schedule: ms.Prepared
    inputs: Inputs
    labeler: Labeler
    end: datetime  # the days' last interval
    incidents: list[Labeled]


def offline(loaded: ms.Loaded, seed: int) -> Offline:
    arm, schedule = loaded.job.candidate, ms.prepare(loaded, seed)
    inputs = replace(schedule.context.inputs, settings=arm.settings)
    end = correlation_report.last_interval(schedule.days)
    labeler = Labeler(loaded.classifiers[arm.classifier], arm.classifier)
    found = correlate(schedule.messages, inputs, until=end)
    incidents = label([(c, inputs) for c in found], schedule.context.field_reports, labeler)
    return Offline(schedule, inputs, labeler, end, incidents)


def measure(loaded: ms.Loaded, seed: int) -> list[Incident]:
    """`seed`'s graded incidents."""
    done = offline(loaded, seed)
    return graded(done.incidents, done.schedule.truth.faults)


def graded(found: Iterable[Labeled], faults: Sequence[Fault]) -> list[Incident]:
    """The incidents against the SYNTHETIC `faults`; unclear ones are left out."""
    return [i for done in found if (i := graded_one(done, faults)) is not None]


def graded_one(done: Labeled, faults: Sequence[Fault]) -> Incident | None:
    """One incident as `graded`; None if it is unclear."""
    if done.label is None or done.label.confidence is None:
        raise ValueError("an incident has no label or no confidence")
    grade = metrics.grade(done.correlated.incident, faults)
    stored = warning_rules.record(done.correlated.ranking, done.label)
    errors, truth = warning_rules.errors(stored, grade), labels.label_of(grade)
    if errors is None or truth is None:  # both None if unclear
        return None
    return Incident(errors, truth, done.label.confidence, warning_rules.marked(stored))


Marks = Callable[[Incident], bool]  # does a rule mark it?


# --- The rules' rates ------------------------------------------------------------------------


@dataclass(frozen=True)
class Rate:
    value: float
    low: float  # its 95% interval over schedules drawn with replacement
    high: float

    def text(self) -> str:
        return f"{self.value:.1%} [{self.low:.1%}, {self.high:.1%}]"

    def points(self) -> str:
        """A change, in percentage points."""
        return f"{self.value * 100:+.1f} [{self.low * 100:+.1f}, {self.high * 100:+.1f}]"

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
    resampled = ms.resampled(table)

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


def rules(cut: float) -> dict[str, Marks]:
    """Every rule by name, `LOW_CONFIDENCE` with its `cut`."""

    def stored(name: str) -> Marks:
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


def render(schedules: Sequence[Sequence[Incident]], cut: float, source: Mapping[str, str]) -> str:
    everything = [i for s in schedules for i in s]
    marks = rules(cut)
    results = {n: result(schedules, rule) for n, rule in marks.items()}
    wrong = labels.Rate(sum(i.errors.wrong for i in everything), len(everything))
    header = f"| | Incidents | {' | '.join(marks)} |"
    line = "|---|---:|" + "---:|" * len(marks)

    def row(name: str, some: Sequence[Incident]) -> str:
        cells = (labels.Rate(sum(map(rule, some)), len(some)).text() for rule in marks.values())
        return f"| {name} | {len(some)} | {' | '.join(cells)} |"

    lines = [
        "# Which fixed rule knows when the pipeline is wrong? (development, used to choose)",
        "",
        *(f"- {k}: {v}" for k, v in source.items()),
        f"- D's confidence cut: {cut!r}",
        "",
        f"Baseline: {wrong.text()} incidents wrong (root, label or both). "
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


def current_arm() -> ms.Arm:
    """The current correlator and `classifier@champion`. ValueError unless they are `PIPELINE`,
    which the limits stand beside."""
    champion = classification_report.classifier_champion(MlflowClient())
    arm = ms.Arm(load_settings(), str(champion.version))
    if arm.version != PIPELINE:
        raise ValueError(f"the limits stand beside {PIPELINE}, not {arm.version}")
    return arm


def over_schedules(
    data_dir: Path,
    arm: ms.Arm,
    seeds: Sequence[int],
    workers: int,
    measurement: Callable[[ms.Loaded, int], T],
) -> tuple[list[T], float]:
    """`many_schedules.over_seeds` for one arm."""
    with tempfile.TemporaryDirectory() as cache:
        job = ms.Job(data_dir, Path(cache), baseline=arm, candidate=arm)
        return ms.over_seeds(job, seeds, workers, measurement)


def provenance(arm: ms.Arm, seeds: Sequence[int]) -> dict[str, str]:
    return {
        "Schedules": f"development, {len(seeds)} (seeds {seeds[0]}-{seeds[-1]})",
        "Detector": alarms.model_version(tracking.MODEL, ms.DETECTOR),
        "Correlator and classifier": arm.version,
        "Code": tracking.code_version(),
    }


def publish(data_dir: Path, role: str, arm: ms.Arm, md: str, peak: float) -> None:
    """One MLflow run with the report."""
    days = data_prep.require_processed_days(data_dir, splits.Split.VALIDATION)
    snapshot = data_prep.snapshot(data_dir, days)
    with tracking.start_run(ms.EXPERIMENT, run_name=role) as logged:
        tags = {**tracking.validation_tags(snapshot), "role": role, "pipeline": arm.version}
        mlflow.set_tags(tags)
        mlflow.log_metric("peak_rss_mib", peak)
        mlflow.log_text(md, "report.md")
        log.info("MLflow run %s", logged.info.run_id)


@dataclass(frozen=True)
class Measurement(Generic[T]):
    """A measurement with limits that only every development schedule can judge."""

    role: str  # its MLflow role
    measure: Callable[[ms.Loaded, int], T]  # one seed (a module's function)
    final: Callable[[T], list[Incident]]  # its final incidents, for `require_baseline`
    render: Callable[..., str]  # (one T per seed, the provenance, whole=every seed measured)


def judge(m: Measurement[T], data_dir: Path, *, schedules: int, workers: int) -> str:
    """Measure the first `schedules` development seeds and log one MLflow run; returns the
    report. ValueError as `current_arm` or `m.measure`; with every seed also as
    `require_baseline`. All of them before anything is reported."""
    arm, seeds = current_arm(), ms.DEVELOPMENT[:schedules]
    found, peak = over_schedules(data_dir, arm, seeds, workers, m.measure)
    whole = len(seeds) == len(ms.DEVELOPMENT)
    if whole:
        require_baseline([i for one in found for i in m.final(one)])
    md = m.render(found, provenance(arm, seeds), whole=whole)
    publish(data_dir, m.role if whole else f"{m.role}-partial", arm, md, peak)
    return md


def command(m: Measurement[T], doc: str | None, argv: list[str] | None) -> int:
    """`m`'s command line: `judge` it and write the report; 1 if it cannot."""
    ap = _parser(doc)
    ap.add_argument("--schedules", type=int, default=len(ms.DEVELOPMENT))
    args = ap.parse_args(argv)
    return _written(lambda: judge(m, args.data_dir, schedules=args.schedules, workers=args.workers))


def _parser(doc: str | None) -> argparse.ArgumentParser:
    ap = argparse.ArgumentParser(description=doc, formatter_class=argparse.RawTextHelpFormatter)
    ap.add_argument("--data-dir", type=Path, default=Path("data"))
    ap.add_argument("--workers", type=int, default=ms.WORKERS, help="processes (each ~1 GiB)")
    return ap


def _written(report: Callable[[], str]) -> int:
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
    try:
        sys.stdout.write(report())
    except cli.RUN_ERRORS as exc:
        log.error("%s", exc)
        return 1
    return 0


def run(data_dir: Path, *, workers: int = ms.WORKERS) -> str:
    """Measure the rules on the development schedules and log one MLflow run; returns the
    report. ValueError as `current_arm` or `require_baseline`, before any rule is reported."""
    arm = current_arm()
    schedules, peak = over_schedules(data_dir, arm, ms.DEVELOPMENT, workers, measure)
    everything = [i for s in schedules for i in s]
    require_baseline(everything)
    md = render(schedules, confidence_cut(everything), provenance(arm, ms.DEVELOPMENT))
    publish(data_dir, ROLE, arm, md, peak)
    return md


def main(argv: list[str] | None = None) -> int:
    args = _parser(__doc__).parse_args(argv)
    return _written(lambda: run(args.data_dir, workers=args.workers))


if __name__ == "__main__":
    sys.exit(main())
