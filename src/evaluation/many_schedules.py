"""Two versions of the correlator and classifier on many fault schedules (milestones 13 to 15).

    python -m evaluation.many_schedules [--judgment [--rerun REASON]] [--workers N]
        [--data-dir data]
    make many-schedules

One schedule holds too few cases to judge a ranking (DECISIONS.md 2026-12-30), so each seed of a
set gives the validation weeks its own SYNTHETIC schedule, in memory (`injector.validation_seed`),
and two **arms** see the same alarms of `DETECTOR`: the **baseline** (Milestone 14's correlator and
`BASELINE_CLASSIFIER`, blind to battery alarms) and the **candidate** (the current settings and
`classifier@champion`). The bar, guards and keep rule are Milestone 15's, fixed before any code
(specs/00-overview.md; method: specs/09-evals.md):
- **per fault, not per incident**, over the impact faults an incident matches **before** any
  splitting: **shared** if one of those incidents matches another impact fault too, else
  **single**. Neither arm can choose its own denominator;
- a fault is **right** if its **main incident**, the one holding most of its cells (then the
  one opened first), ranks its root #1; a fault no incident matches is wrong;
- wrong labels are per incident, each arm over its own (`labels.mislabels`). Beside them, per
  fault: whether any incident graded against it has another label. The same rates under the label
  rule before milestone 15 (`metrics.graded_by_cells`) are reported beside them;
- 95% intervals from a paired bootstrap over schedules.
Beside it the report prints Milestone 11's bars pooled over the schedules (`pooled_bars`) and
whether the injected overloads are real (`overload_check`).

`DEVELOPMENT` seeds are for building and tuning. `JUDGMENT` seeds are read once: only with
`--judgment`, from a clean commit, with arms that differ (exit 2 = refused); a failed run counts,
and another needs `--rerun "<reason>"`, logged with the run and recorded in DECISIONS.md.
Validation days only (Rule 7), on which the models were tuned: optimistic.
"""

from __future__ import annotations

import argparse
import logging
import multiprocessing
import os
import sys
import tempfile
from collections import defaultdict
from collections.abc import Callable, Mapping, Sequence
from concurrent.futures import ProcessPoolExecutor
from dataclasses import asdict, astuple, dataclass, replace
from datetime import date, datetime
from functools import partial
from pathlib import Path
from typing import Any, TypeVar

import mlflow
import numpy as np
import polars as pl
from mlflow import MlflowClient

from classification import columns
from classification.model import Classifier
from common import alarms, process, splits
from common.domain import load_domain
from common.domain.signatures import Predicate, load_signatures
from correlation.config import Settings, correlator_version, load_settings
from correlation.group import Incident, group
from correlation.pipeline import Correlated, correlate
from correlation.service import load_labeler
from evaluation import (
    classification_report,
    correlation_report,
    final_eval,
    ground_truth,
    labels,
    mesh_bars,
    metrics,
    overload_check,
    pooled_bars,
    report,
)
from evaluation.ground_truth import Fault
from evaluation.m11_bars import MAX_MISLABELS
from evaluation.mesh_bars import IMPACTS, MAX_FALSE_PER_DAY, SEVERAL, Bar, bar_table
from models import cli, detectors, tracking
from producer import data_prep, injector, replay

log = logging.getLogger("evaluation.many_schedules")

EXPERIMENT = "many-schedules"
DEVELOPMENT = range(900001, 900161)
JUDGMENT = range(930001, 930161)
JUDGMENT_ROLE = "judgment-m15"  # its runs' tag: earlier milestones' judgments are not one
DETECTOR = "2"  # both arms'
BASELINE_CLASSIFIER = "7"
WORKERS = 4  # processes, each with its own model and days of telemetry (R1)

MIN_FALL = 0.05  # the judged wrong-label rate's, at the interval's cautious end, to keep the fix
MAX_WORSE = 0.01  # each guard on a rate
_WORSE = f"{MAX_WORSE * 100:.0f} point"
_DRAWS = 10_000


# --- Grading one schedule --------------------------------------------------------------------


@dataclass(frozen=True)
class Tally:
    """Some faults' results in one arm."""

    faults: int = 0
    root_first: int = 0  # the main incident ranks the fault's root #1
    spread: int = 0  # matched by 2+ incidents
    labeled: int = 0  # the main incident is labeled with the fault's type
    mislabeled: int = 0  # some incident graded against it is not

    def __add__(self, other: Tally) -> Tally:
        return Tally(*(a + b for a, b in zip(astuple(self), astuple(other), strict=True)))


@dataclass(frozen=True)
class Pair:
    """The same faults in both arms."""

    baseline: Tally = Tally()
    candidate: Tally = Tally()

    def __add__(self, other: Pair) -> Pair:
        return Pair(self.baseline + other.baseline, self.candidate + other.candidate)


@dataclass(frozen=True)
class ArmResult:
    """One arm's incidents on one schedule, with each incident's category."""

    incidents: Sequence[Correlated]
    category: Mapping[str, str]  # incident ID -> predicted fault category
    mislabels: labels.Mislabels
    by_cells: labels.Mislabels  # under the label rule before milestone 15


@dataclass(frozen=True)
class Graded:
    """One schedule: its shared and single faults by fault type, and per arm (baseline,
    candidate) the false incidents (matching no fault) and the wrong labels by true category."""

    seed: int
    days: int
    shared: dict[str, Pair]
    single: dict[str, Pair]
    false_incidents: tuple[int, int]
    mislabels: tuple[labels.Mislabels, labels.Mislabels]
    by_cells: tuple[labels.Mislabels, labels.Mislabels]


def grade(
    seed: int,
    days: int,
    faults: Sequence[Fault],
    *,
    unsplit: Sequence[Incident],
    arms: tuple[ArmResult, ArmResult],
) -> Graded:
    """Both `arms`' incidents (baseline, candidate) on one schedule against its SYNTHETIC
    `faults`, grouped by the `unsplit` incidents (module docstring)."""
    together: dict[str, bool] = defaultdict(bool)  # fault ID -> ever in one incident with another
    for i in unsplit:
        found = _impact_faults(i, faults)
        for f in found:
            together[f.fault_id] |= len(found) >= SEVERAL
    base, cand = (_by_fault(a.incidents, faults) for a in arms)
    shared: dict[str, Pair] = defaultdict(Pair)
    single: dict[str, Pair] = defaultdict(Pair)
    for f in faults:
        if f.fault_id in together:
            faults_like_it = shared if together[f.fault_id] else single
            faults_like_it[f.fault_type] += Pair(
                *(
                    _tally(f, matched.get(f.fault_id, []), arm.category, faults)
                    for matched, arm in zip((base, cand), arms, strict=True)
                )
            )
    false = [sum(not metrics.matched_faults(c.incident, faults) for c in a.incidents) for a in arms]
    return Graded(
        seed,
        days,
        dict(shared),
        dict(single),
        (false[0], false[1]),
        (arms[0].mislabels, arms[1].mislabels),
        (arms[0].by_cells, arms[1].by_cells),
    )


def _impact_faults(incident: Incident, faults: Sequence[Fault]) -> list[Fault]:
    return [f for f in metrics.matched_faults(incident, faults) if f.impact in IMPACTS]


def _by_fault(
    incidents: Sequence[Correlated], faults: Sequence[Fault]
) -> dict[str, list[Correlated]]:
    """Impact fault ID -> the incidents matching it."""
    found: dict[str, list[Correlated]] = defaultdict(list)
    for c in incidents:
        for f in _impact_faults(c.incident, faults):
            found[f.fault_id].append(c)
    return found


def main_incident(fault: Fault, incidents: Sequence[Correlated]) -> Correlated:
    """The one holding most of the fault's cells, then the one opened first. The ID, a hash
    that changes with the correlator version, decides only between incidents opened together."""
    cells = set(fault.cells)

    def order(c: Correlated) -> tuple[int, datetime, str]:
        i = c.incident
        return -len(cells & set(i.affected_cells)), i.opened_at, i.incident_id

    return min(incidents, key=order)


def _tally(
    fault: Fault,
    incidents: Sequence[Correlated],
    category: Mapping[str, str],
    faults: Sequence[Fault],
) -> Tally:
    if not incidents:
        return Tally(faults=1)
    main = main_incident(fault, incidents)
    return Tally(
        faults=1,
        root_first=int(fault.rank_in(main.ranking.candidates) == 1),
        spread=int(len(incidents) >= SEVERAL),
        labeled=int(category[main.incident.incident_id] == fault.fault_type),
        mislabeled=int(
            any(
                category[c.incident.incident_id] != fault.fault_type
                for c in incidents
                if metrics.grade(c.incident, faults).fault == fault
            )
        ),
    )


# --- Over all schedules ----------------------------------------------------------------------


@dataclass(frozen=True)
class Estimate:
    """A rate in both arms and its change (candidate - baseline), each with its 95% interval."""

    baseline: float
    candidate: float
    candidate_ci: tuple[float, float]
    change: float
    change_ci: tuple[float, float]


def estimate(rows: Sequence[tuple[float, float, float, float]]) -> Estimate:
    """From one (baseline count and total, candidate count and total) per schedule: the pooled
    rates, and percentile intervals over schedules drawn with replacement, the same draw for both
    arms. Raises ValueError if an arm's totals are all 0."""
    table = np.array(rows, dtype=float)
    base, base_total, cand, cand_total = table.sum(axis=0)
    if not (base_total and cand_total):
        raise ValueError("nothing to rate: no schedule has any")
    b, bn, c, cn = resampled(table)
    some = (bn > 0) & (cn > 0)
    b, bn, c, cn = b[some], bn[some], c[some], cn[some]
    return Estimate(
        base / base_total,
        cand / cand_total,
        interval(c / cn),
        # From the counts: a difference of two rates would round a change on a limit past it.
        (cand * base_total - base * cand_total) / (base_total * cand_total),
        interval((c * bn - b * cn) / (bn * cn)),
    )


def resampled(table: np.ndarray) -> np.ndarray:
    """One row per column of `table` (a row per schedule): its sums over schedules drawn with
    replacement, always the same draws."""
    draws = np.random.default_rng(0).integers(len(table), size=(_DRAWS, len(table)))
    return np.moveaxis(table[draws].sum(axis=1), -1, 0)


def interval(values: np.ndarray) -> tuple[float, float]:
    """The 95% percentile interval of resampled `values`."""
    low, high = np.quantile(values, (0.025, 0.975))
    return float(low), float(high)


def _total(by_type: Mapping[str, Pair]) -> Pair:
    return sum(by_type.values(), Pair())


@dataclass(frozen=True)
class Result:
    shared_root: Estimate
    shared_labeled: Estimate
    single_root: Estimate
    single_spread: Estimate
    single_labeled: Estimate
    false_per_day: Estimate
    mislabels: dict[str, Estimate]  # wrong labels per incident, by `judged` and `guarded` type
    any_mislabel: Estimate  # faults of the `judged` type with any wrongly labeled incident
    shared: dict[str, Pair]  # by fault type, over all schedules
    single: dict[str, Pair]
    # Pooled counts per arm, under the label rule and under the one before milestone 15.
    pooled: tuple[labels.Mislabels, labels.Mislabels]
    pooled_by_cells: tuple[labels.Mislabels, labels.Mislabels]


def judged() -> str:
    """The fault type whose labels Milestone 15 is about: a site that loses its power."""
    (fault,) = (f.name for f in load_domain().faults.values() if f.power_loss)
    return fault


def guarded() -> list[str]:
    """The other real fault types, but an overload: nearly never caught, so hardly any incident."""
    return sorted(
        s.fault
        for s in load_signatures().values()
        if s.predicate is not Predicate.OVERLOAD and s.fault != judged()
    )


def summarize(graded: Sequence[Graded]) -> Result:
    shared, single = [_total(g.shared) for g in graded], [_total(g.single) for g in graded]

    def rate(pairs: Sequence[Pair], field: str) -> Estimate:
        return estimate(
            [
                (
                    getattr(p.baseline, field),
                    p.baseline.faults,
                    getattr(p.candidate, field),
                    p.candidate.faults,
                )
                for p in pairs
            ]
        )

    def wrong(category: str) -> Estimate:
        pairs = [[m.by_category[category] for m in g.mislabels] for g in graded]
        return estimate([(b.wrong, b.total, c.wrong, c.total) for b, c in pairs])

    return Result(
        shared_root=rate(shared, "root_first"),
        shared_labeled=rate(shared, "labeled"),
        single_root=rate(single, "root_first"),
        single_spread=rate(single, "spread"),
        single_labeled=rate(single, "labeled"),
        false_per_day=estimate(
            [(g.false_incidents[0], g.days, g.false_incidents[1], g.days) for g in graded]
        ),
        mislabels={t: wrong(t) for t in (judged(), *guarded())},
        any_mislabel=rate(
            [g.shared.get(judged(), Pair()) + g.single.get(judged(), Pair()) for g in graded],
            "mislabeled",
        ),
        shared=_by_type([g.shared for g in graded]),
        single=_by_type([g.single for g in graded]),
        pooled=_per_arm([g.mislabels for g in graded]),
        pooled_by_cells=_per_arm([g.by_cells for g in graded]),
    )


def _per_arm(
    each: Sequence[tuple[labels.Mislabels, labels.Mislabels]],
) -> tuple[labels.Mislabels, labels.Mislabels]:
    pool = pooled_bars.pooled_mislabels
    return pool([b for b, _ in each]), pool([c for _, c in each])


def _by_type(rows: Sequence[Mapping[str, Pair]]) -> dict[str, Pair]:
    out: dict[str, Pair] = defaultdict(Pair)
    for row in rows:
        for t, p in row.items():
            out[t] += p
    return {t: out[t] for t in sorted(out)}


def guards(r: Result) -> list[Bar]:
    """Milestone 15's guards: the whole interval inside the limit."""

    def falls(name: str, e: Estimate) -> Bar:
        return Bar(name, f"falls <= {_WORSE}", _change(e), e.change_ci[0] >= -MAX_WORSE)

    def rises(name: str, e: Estimate) -> Bar:
        return Bar(name, f"rises <= {_WORSE}", _change(e), e.change_ci[1] <= MAX_WORSE)

    return [
        falls("Shared faults, root #1", r.shared_root),
        falls("Single faults, root #1", r.single_root),
        rises("Single faults matched by 2+ incidents", r.single_spread),
        falls("Single faults, main incident labeled right", r.single_labeled),
        *(rises(f"Wrong labels, {t}", r.mislabels[t]) for t in guarded()),
        Bar(
            "False incidents per day",
            f"<= {MAX_FALSE_PER_DAY:.1f}",
            f"{r.false_per_day.baseline:.2f} -> {r.false_per_day.candidate:.2f} "
            f"[{r.false_per_day.candidate_ci[0]:.2f}, {r.false_per_day.candidate_ci[1]:.2f}]",
            r.false_per_day.candidate_ci[1] <= MAX_FALSE_PER_DAY,
        ),
    ]


def bars(r: Result) -> list[Bar]:
    wrong = r.mislabels[judged()]
    return [
        Bar(
            f"Wrong labels, {judged()}",
            f"<= {MAX_MISLABELS:.0%}",
            _change(wrong),
            wrong.candidate <= MAX_MISLABELS,
        ),
        *guards(r),
    ]


def keep(r: Result) -> bool:
    """Whether the candidate is kept: every guard holds and the judged wrong labels fall
    enough."""
    return all(g.met for g in guards(r)) and r.mislabels[judged()].change_ci[1] <= -MIN_FALL


def _change(e: Estimate) -> str:
    low, high = e.change_ci
    return (
        f"{e.baseline:.1%} -> {e.candidate:.1%} "
        f"({e.change * 100:+.1f} points [{low * 100:+.1f}, {high * 100:+.1f}])"
    )


# --- Scoring the schedules (one process each) ------------------------------------------------


@dataclass(frozen=True)
class Arm:
    settings: Settings
    classifier: str  # registered version

    @property
    def version(self) -> str:
        return (
            f"{correlator_version(self.settings)}, "
            f"{alarms.model_version(tracking.CLASSIFIER, self.classifier)}"
        )


@dataclass(frozen=True)
class Job:
    """What every schedule is scored with."""

    data_dir: Path
    cache: Path  # downloaded models; outlives the workers (their bundled code is in it)
    baseline: Arm
    candidate: Arm


@dataclass(frozen=True)
class Loaded:
    job: Job
    detector: tracking.Champion
    classifiers: dict[str, Classifier]
    normal: pl.DataFrame  # the days' load ratio without faults (`overload_check`)


def _models(job: Job) -> tuple[tracking.Champion, dict[str, Classifier]]:
    client = MlflowClient()
    return tracking.load_version(client, DETECTOR, cache=job.cache), {
        v: load_labeler(client, v, cache=job.cache).classifier
        for v in {job.baseline.classifier, job.candidate.classifier}
    }


def _load(job: Job) -> Loaded:
    days = list(data_prep.require_processed_days(job.data_dir, splits.Split.VALIDATION))
    normal = replay.telemetry_for(job.data_dir, days).rows
    return Loaded(job, *_models(job), normal.select("cell_id", "interval_start", "load_ratio"))


T = TypeVar("T")

_worker: Loaded  # set once per worker process, by `_start`


def _start(job: Job) -> None:
    global _worker
    _worker = _load(job)


@dataclass(frozen=True)
class SeedScore:
    graded: Graded
    earlier: pooled_bars.ScheduleBars  # Milestone 11's bars
    overload: overload_check.OverloadCheck
    fingerprint: str  # the schedule's


def _on_worker(measure: Callable[[Loaded, int], T], seed: int) -> tuple[T, float]:
    out = measure(_worker, seed)
    return out, process.check_budget(EXPERIMENT, detectors.load_config().memory_budget_mib)


@dataclass(frozen=True)
class Prepared:
    """One schedule, scored by the detector and ready to correlate."""

    days: list[date]
    truth: ground_truth.GroundTruth
    alarm_rows: pl.DataFrame  # the detector's, as `metrics.evaluate` reads them
    gaps: pl.DataFrame
    messages: list[alarms.AlarmMessage]
    context: correlation_report.Context


def prepare(loaded: Loaded, seed: int) -> Prepared:
    """`seed`'s schedule. ValueError if the detector was packaged with other features."""
    data_dir, split = loaded.job.data_dir, splits.Split.VALIDATION
    days = list(data_prep.require_processed_days(data_dir, split))
    with injector.validation_seed(seed):
        truth = ground_truth.built(data_dir, split)
        scoring, frame = labels.scoring_of(loaded.detector, data_dir, days)
        gaps = report.gaps(frame)
        del frame  # the days' features: not held beside the evidence
        messages, context = labels.alarms_in_context(data_dir, split, days, scoring, truth)
    return Prepared(days, truth, scoring.alarms, gaps, messages, context)


def score(loaded: Loaded, seed: int) -> SeedScore:
    """`seed`'s schedule scored by the detector, correlated and labeled by both arms, graded.
    ValueError if the detector was packaged with other features."""
    job, p = loaded.job, prepare(loaded, seed)
    days, truth, messages, context = p.days, p.truth, p.messages, p.context
    index = context.inputs.index
    outcomes = metrics.evaluate(
        p.alarm_rows, truth.faults, days=days, index=index, gaps=p.gaps
    ).outcomes

    until = correlation_report.last_interval(days)
    unsplit = group(messages, index, settings=job.baseline.settings, until=until)

    def run_arm(arm: Arm) -> tuple[ArmResult, pooled_bars.ArmBars]:
        inputs = replace(context.inputs, settings=arm.settings)
        incidents = correlate(messages, inputs, until=until)
        rows = labels.incident_frame(incidents, replace(context, inputs=inputs), truth.faults)
        predicted = loaded.classifiers[arm.classifier].predict(rows)
        category = predicted.select(columns.KEY, columns.CATEGORY).iter_rows()
        mesh = mesh_bars.measure(outcomes, incidents, truth.faults, days=days, index=index)
        wrong = labels.mislabels(rows, predicted)
        by_cells = labels.mislabels(rows, predicted, truth=labels.BY_CELLS)
        result = ArmResult(incidents, dict(category), wrong, by_cells)
        return result, pooled_bars.ArmBars(mesh, wrong)

    (base, base_bars), (cand, cand_bars) = run_arm(job.baseline), run_arm(job.candidate)
    return SeedScore(
        grade(seed, len(days), truth.faults, unsplit=unsplit, arms=(base, cand)),
        pooled_bars.ScheduleBars(seed, outcomes, tuple(truth.faults), base_bars, cand_bars),
        overload_check.check(context.inputs.evidence, loaded.normal, truth.faults),
        truth.fingerprint,
    )


@dataclass(frozen=True)
class Scored:
    seeds: list[SeedScore]
    peak_rss_mib: float  # the largest worker's


def pool(
    workers: int, *, initializer: Callable[..., None] | None = None, initargs: tuple[Any, ...] = ()
) -> ProcessPoolExecutor:
    """`workers` fresh processes that share the cores (the thread limit is read by polars when a
    worker imports it)."""
    os.environ["POLARS_MAX_THREADS"] = str(max(1, (os.cpu_count() or 1) // workers))
    return ProcessPoolExecutor(
        workers, multiprocessing.get_context("spawn"), initializer=initializer, initargs=initargs
    )


def over_seeds(
    job: Job, seeds: Sequence[int], workers: int, measure: Callable[[Loaded, int], T]
) -> tuple[list[T], float]:
    """`measure` (a module's function) of every seed, in seed order, over `workers` processes,
    and the largest one's peak memory in MiB."""
    _models(job)  # downloads each model once, before the workers share the copies
    done, peaks = [], []
    with pool(workers, initializer=_start, initargs=(job,)) as shared:
        for out, peak in shared.map(partial(_on_worker, measure), seeds):
            done.append(out)
            peaks.append(peak)
            if len(done) % 20 == 0:
                log.info("%d of %d schedules", len(done), len(seeds))
    return done, max(peaks)


def score_all(job: Job, seeds: Sequence[int], workers: int) -> Scored:
    """Every seed's schedule scored, as `over_seeds`."""
    return Scored(*over_seeds(job, seeds, workers, score))


# --- Report and run --------------------------------------------------------------------------


def require_judgment_allowed(job: Job, *, code: str, earlier: int, rerun: str | None) -> None:
    """cli.RefusedError unless the judgment seeds may be read now: from a clean commit, never
    read before (`earlier` runs, failed ones included) unless `rerun` gives the reason, and with
    arms that differ."""
    final_eval.require_committed(code)
    if earlier and not rerun:
        raise cli.RefusedError(
            f"the judgment schedules were already read ({earlier} run(s)); a rerun needs "
            '--rerun "<reason>", recorded in DECISIONS.md'
        )
    if job.baseline == job.candidate:
        raise cli.RefusedError("both arms are the same: there is nothing to judge")


def render(r: Result, provenance: Mapping[str, str], seeds: Sequence[SeedScore]) -> str:
    return "\n".join(
        [
            f"# {judged()} labels on many schedules (Milestone 15)",
            "",
            *(f"- {k}: {v}" for k, v in provenance.items()),
            "",
            "Faults, schedules and topology are SYNTHETIC; load / latency / drop KPIs are MODELED. "
            "Every schedule shares the same traffic days, on which the models were tuned: the "
            "intervals cover the draw of faults only, and the rates are optimistic.",
            "",
            *bar_table(bars(r)),
            "",
            f"Keep rule (every guard holds, the {judged()} rate falls >= {MIN_FALL * 100:.0f} "
            f"points at the interval's cautious end): **{'met' if keep(r) else 'not met'}**.",
            "",
            f"Reported, no bar: {judged()} faults with any wrongly labeled incident "
            f"{_change(r.any_mislabel)}; shared faults labeled right {_change(r.shared_labeled)}.",
            *_type_table("Shared faults", r.shared),
            *_type_table("Single faults", r.single),
            *_rule_table(r),
            *pooled_bars.render([s.earlier for s in seeds]),
            *overload_check.render(_overload(seeds)),
            "",
        ]
    )


def _overload(seeds: Sequence[SeedScore]) -> overload_check.OverloadCheck:
    return sum((s.overload for s in seeds), overload_check.OverloadCheck())


def _type_table(title: str, by_type: Mapping[str, Pair]) -> list[str]:
    rows = [*by_type.items(), ("**overall**", _total(by_type))]
    return [
        "",
        f"## {title} (baseline -> candidate)",
        "",
        "| Fault type | Faults | Root #1 | Matched by 2+ incidents | Labeled right "
        "| Any wrong label |",
        "|---|---:|---:|---:|---:|---:|",
        *(
            f"| {t} | {p.baseline.faults} | {p.baseline.root_first} -> {p.candidate.root_first} "
            f"| {p.baseline.spread} -> {p.candidate.spread} "
            f"| {p.baseline.labeled} -> {p.candidate.labeled} "
            f"| {p.baseline.mislabeled} -> {p.candidate.mislabeled} |"
            for t, p in rows
        ),
    ]


def _rule_table(r: Result) -> list[str]:
    """Wrong labels under both label rules, per arm."""
    (base, cand), (old_base, old_cand) = r.pooled, r.pooled_by_cells
    arms = (old_base, base, old_cand, cand)
    return [
        "",
        "## Wrong labels under both label rules",
        "",
        "Earlier rule: the matched fault sharing the most cells, then the lower ID. Current rule: "
        "the fault most of the incident's alarms fall on, then the nearest onset; unclear "
        "incidents are in no rate.",
        "",
        "| True category | Baseline, earlier rule | Baseline | Candidate, earlier rule "
        "| Candidate |",
        "|---|---:|---:|---:|---:|",
        *(
            f"| {t} | " + " | ".join(m.by_category[t].text() for m in arms) + " |"
            for t in load_domain().faults
        ),
        "| **overall** | " + " | ".join(m.overall.text() for m in arms) + " |",
        "| Unclear | " + " | ".join(str(m.unclear) for m in arms) + " |",
    ]


def mlflow_metrics(r: Result) -> dict[str, float]:
    named = {
        "shared.root_first": r.shared_root,
        "shared.labeled": r.shared_labeled,
        "single.root_first": r.single_root,
        "single.spread": r.single_spread,
        "single.labeled": r.single_labeled,
        "false_per_day": r.false_per_day,
        "any_mislabel": r.any_mislabel,
        **{f"mislabels.{t}": e for t, e in r.mislabels.items()},
    }
    out = {
        "keep": float(keep(r)),
        "unclear.baseline": float(r.pooled[0].unclear),
        "unclear.candidate": float(r.pooled[1].unclear),
    }
    for name, e in named.items():
        out |= {
            f"{name}.baseline": e.baseline,
            f"{name}.candidate": e.candidate,
            f"{name}.change": e.change,
            f"{name}.change_low": e.change_ci[0],
            f"{name}.change_high": e.change_ci[1],
        }
    return out


def run(
    data_dir: Path, *, judgment: bool = False, rerun: str | None = None, workers: int = WORKERS
) -> str:
    """Score the development (or, once, the judgment) schedules and log one MLflow run; returns
    the report. Raises cli.RefusedError (`require_judgment_allowed`), ValueError as `score`."""
    champion = classification_report.classifier_champion(MlflowClient())
    role, seeds = (JUDGMENT_ROLE, JUDGMENT) if judgment else ("development", DEVELOPMENT)
    code = tracking.code_version()
    with tempfile.TemporaryDirectory() as cache:
        job = Job(
            data_dir,
            Path(cache),
            baseline=Arm(
                load_settings().model_copy(update={"battery_lookback": 0}), BASELINE_CLASSIFIER
            ),
            candidate=Arm(load_settings(), str(champion.version)),
        )
        if judgment:
            earlier = final_eval.earlier_runs(
                splits.Split.VALIDATION, experiment=EXPERIMENT, role=role
            )
            require_judgment_allowed(job, code=code, earlier=earlier, rerun=rerun)
        with tracking.start_run(EXPERIMENT, run_name=f"{EXPERIMENT}-{role}"):
            # Tagged before any schedule is read: a failed judgment counts as read.
            snapshot = data_prep.snapshot(
                data_dir, data_prep.require_processed_days(data_dir, splits.Split.VALIDATION)
            )
            arms = {"baseline": job.baseline.version, "candidate": job.candidate.version}
            why = {"rerun_reason": rerun} if rerun else {}
            mlflow.set_tags({**tracking.validation_tags(snapshot), "role": role, **arms, **why})
            scored = score_all(job, seeds, workers)
            result = summarize([s.graded for s in scored.seeds])
            md = render(
                result,
                {
                    "Schedules": f"{role}, {len(seeds)} (seeds {seeds[0]}-{seeds[-1]})",
                    "Detector (both arms)": alarms.model_version(tracking.MODEL, DETECTOR),
                    "Baseline": job.baseline.version,
                    "Candidate": job.candidate.version,
                    "Code": code,
                    **({"Rerun": rerun} if rerun else {}),
                },
                scored.seeds,
            )
            overload = {
                f"overload.{k}": float(v) for k, v in asdict(_overload(scored.seeds)).items()
            }
            mlflow.log_metrics(
                {**mlflow_metrics(result), **overload, "peak_rss_mib": scored.peak_rss_mib}
            )
            mlflow.log_dict(
                {str(s.graded.seed): s.fingerprint for s in scored.seeds}, "schedules.json"
            )
            mlflow.log_text(md, "report.md")
    return md


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawTextHelpFormatter)
    ap.add_argument("--data-dir", type=Path, default=Path("data"))
    ap.add_argument("--judgment", action="store_true", help="the judgment schedules, once")
    ap.add_argument("--rerun", metavar="REASON", help="why the judgment may be read again")
    ap.add_argument("--workers", type=int, default=WORKERS, help="processes (memory: each ~1 GiB)")
    args = ap.parse_args(argv)
    if args.rerun and not args.judgment:
        ap.error("--rerun is for --judgment")
    if args.workers < 1:  # refused here: a judgment that fails later counts as read
        ap.error("--workers must be at least 1")
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
    try:
        md = run(args.data_dir, judgment=args.judgment, rerun=args.rerun, workers=args.workers)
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
