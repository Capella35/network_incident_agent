"""Milestone 13: two versions of the correlator and classifier on many fault schedules.

    python -m evaluation.many_schedules [--judgment [--rerun REASON]] [--workers N]
        [--data-dir data]
    make many-schedules

One schedule holds too few cases to judge a ranking (DECISIONS.md 2026-12-30), so each seed of a
set gives the validation weeks its own SYNTHETIC schedule, in memory (`injector.validation_seed`),
and two **arms** see the same alarms of `DETECTOR`: the **baseline** (Milestone 12's
correlator, `split` off, and `BASELINE_CLASSIFIER`) and the **candidate** (the current settings and
`classifier@champion`). How it is judged was fixed before any code (specs/09-evals.md, Milestone
13; the bars in specs/00-overview.md):
- **per fault, not per incident**, over impact faults a baseline incident matches: **shared** if
  one of those incidents matches another impact fault too, else **single**. The baseline alone
  decides, so a candidate cannot choose its own denominator;
- a fault is **right** if its **main incident**, the one holding most of its cells (then the
  one opened first), ranks its root #1; a fault no incident matches is wrong;
- 95% intervals from a paired bootstrap over schedules.
Beside it the report prints Milestone 11's bars pooled over the schedules (`pooled_bars`).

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
from collections.abc import Mapping, Sequence
from concurrent.futures import ProcessPoolExecutor
from dataclasses import astuple, dataclass, replace
from datetime import datetime
from pathlib import Path

import mlflow
import numpy as np
from mlflow import MlflowClient

from classification import columns
from classification.model import Classifier
from common import alarms, process, splits
from correlation.config import Settings, correlator_version, load_settings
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
    pooled_bars,
    report,
    validation_report,
)
from evaluation.ground_truth import Fault
from evaluation.mesh_bars import IMPACTS, SEVERAL, Bar, bar_table
from models import cli, detectors, tracking, tune
from producer import data_prep, injector
from streaming import offline

log = logging.getLogger("evaluation.many_schedules")

EXPERIMENT = "many-schedules"
DEVELOPMENT = range(900001, 900161)
JUDGMENT = range(910001, 910161)
DETECTOR = "2"  # both arms': Milestone 13 changes no detector
BASELINE_CLASSIFIER = "8"
WORKERS = 4  # processes, each with its own model and days of telemetry (R1)

ROOT_BAR = 0.60  # shared faults, root #1
MIN_GAIN = 0.10  # shared faults' gain, at the interval's lower end, to keep the fix
MAX_WORSE = 0.01  # each single-fault guard
MAX_FALSE_PER_DAY = 1.0
_DRAWS = 10_000


# --- Grading one schedule --------------------------------------------------------------------


@dataclass(frozen=True)
class Tally:
    """Some faults' results in one arm."""

    faults: int = 0
    root_first: int = 0  # the main incident ranks the fault's root #1
    spread: int = 0  # matched by 2+ incidents
    labeled: int = 0  # the main incident is labeled with the fault's type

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


@dataclass(frozen=True)
class Graded:
    """One schedule: its shared and single faults by fault type, and each arm's false
    incidents (matching no fault)."""

    seed: int
    days: int
    shared: dict[str, Pair]
    single: dict[str, Pair]
    false_incidents: tuple[int, int]  # baseline, candidate


def grade(
    seed: int, days: int, faults: Sequence[Fault], baseline: ArmResult, candidate: ArmResult
) -> Graded:
    """Both arms' incidents on one schedule against its SYNTHETIC `faults` (module docstring)."""
    base, base_false = _by_fault(baseline, faults)
    cand, cand_false = _by_fault(candidate, faults)
    together = {
        f
        for c in baseline.incidents
        if len(found := _impact_faults(c, faults)) >= SEVERAL
        for f in (x.fault_id for x in found)
    }
    shared: dict[str, Pair] = defaultdict(Pair)
    single: dict[str, Pair] = defaultdict(Pair)
    for f in faults:
        if f.fault_id in base:
            group = shared if f.fault_id in together else single
            group[f.fault_type] += Pair(
                _tally(f, base[f.fault_id], baseline.category),
                _tally(f, cand.get(f.fault_id, []), candidate.category),
            )
    return Graded(seed, days, dict(shared), dict(single), (base_false, cand_false))


def _impact_faults(c: Correlated, faults: Sequence[Fault]) -> list[Fault]:
    return [f for f in metrics.matched_faults(c.incident, faults) if f.impact in IMPACTS]


def _by_fault(arm: ArmResult, faults: Sequence[Fault]) -> tuple[dict[str, list[Correlated]], int]:
    """Impact fault ID -> the incidents matching it; and how many incidents match no fault."""
    found: dict[str, list[Correlated]] = defaultdict(list)
    false = 0
    for c in arm.incidents:
        matched = metrics.matched_faults(c.incident, faults)
        false += not matched
        for f in matched:
            if f.impact in IMPACTS:
                found[f.fault_id].append(c)
    return found, false


def main_incident(fault: Fault, incidents: Sequence[Correlated]) -> Correlated:
    """The one holding most of the fault's cells, then the one opened first. The ID, a hash
    that changes with the correlator version, decides only between incidents opened together."""
    cells = set(fault.cells)

    def order(c: Correlated) -> tuple[int, datetime, str]:
        i = c.incident
        return -len(cells & set(i.affected_cells)), i.opened_at, i.incident_id

    return min(incidents, key=order)


def _tally(fault: Fault, incidents: Sequence[Correlated], category: Mapping[str, str]) -> Tally:
    if not incidents:
        return Tally(faults=1)
    main = main_incident(fault, incidents)
    return Tally(
        faults=1,
        root_first=int(fault.rank_in(main.ranking.candidates) == 1),
        spread=int(len(incidents) >= SEVERAL),
        labeled=int(category[main.incident.incident_id] == fault.fault_type),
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


def estimate(rows: Sequence[tuple[float, float, float]]) -> Estimate:
    """From one (baseline count, candidate count, total) per schedule: the pooled rates, and
    percentile intervals over schedules drawn with replacement, the same draw for both arms.
    Raises ValueError if the totals are all 0."""
    table = np.array(rows, dtype=float)
    base, cand, total = table.sum(axis=0)
    if total == 0:
        raise ValueError("nothing to rate: no schedule has any")
    draws = np.random.default_rng(0).integers(len(table), size=(_DRAWS, len(table)))
    b, c, n = np.moveaxis(table[draws].sum(axis=1), -1, 0)
    b, c, n = b[n > 0], c[n > 0], n[n > 0]
    return Estimate(
        base / total,
        cand / total,
        _interval(c / n),
        (cand - base) / total,
        _interval((c - b) / n),
    )


def _interval(values: np.ndarray) -> tuple[float, float]:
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
    shared: dict[str, Pair]  # by fault type, over all schedules
    single: dict[str, Pair]


def summarize(graded: Sequence[Graded]) -> Result:
    shared, single = [_total(g.shared) for g in graded], [_total(g.single) for g in graded]

    def rate(pairs: Sequence[Pair], field: str) -> Estimate:
        return estimate(
            [
                (getattr(p.baseline, field), getattr(p.candidate, field), p.baseline.faults)
                for p in pairs
            ]
        )

    return Result(
        shared_root=rate(shared, "root_first"),
        shared_labeled=rate(shared, "labeled"),
        single_root=rate(single, "root_first"),
        single_spread=rate(single, "spread"),
        single_labeled=rate(single, "labeled"),
        false_per_day=estimate([(*g.false_incidents, g.days) for g in graded]),
        shared=_by_type([g.shared for g in graded]),
        single=_by_type([g.single for g in graded]),
    )


def _by_type(rows: Sequence[Mapping[str, Pair]]) -> dict[str, Pair]:
    out: dict[str, Pair] = defaultdict(Pair)
    for row in rows:
        for t, p in row.items():
            out[t] += p
    return {t: out[t] for t in sorted(out)}


def guards(r: Result) -> list[Bar]:
    """Milestone 13's guards: the whole interval inside the limit."""
    points = f"{MAX_WORSE:.0%} point".replace("%", "")
    return [
        Bar(
            "Single faults, root #1",
            f"falls <= {points}",
            _change(r.single_root),
            r.single_root.change_ci[0] >= -MAX_WORSE,
        ),
        Bar(
            "Single faults matched by 2+ incidents",
            f"rises <= {points}",
            _change(r.single_spread),
            r.single_spread.change_ci[1] <= MAX_WORSE,
        ),
        Bar(
            "Single faults, main incident labeled right",
            f"falls <= {points}",
            _change(r.single_labeled),
            r.single_labeled.change_ci[0] >= -MAX_WORSE,
        ),
        Bar(
            "False incidents per day",
            f"<= {MAX_FALSE_PER_DAY:.1f}",
            f"{r.false_per_day.baseline:.2f} -> {r.false_per_day.candidate:.2f} "
            f"[{r.false_per_day.candidate_ci[0]:.2f}, {r.false_per_day.candidate_ci[1]:.2f}]",
            r.false_per_day.candidate_ci[1] <= MAX_FALSE_PER_DAY,
        ),
    ]


def bars(r: Result) -> list[Bar]:
    root = r.shared_root
    return [
        Bar(
            "Shared faults, root #1",
            f">= {ROOT_BAR:.0%}",
            _change(root),
            root.candidate >= ROOT_BAR,
        ),
        *guards(r),
    ]


def keep(r: Result) -> bool:
    """Whether the candidate is kept: every guard holds and shared faults gain enough."""
    return all(g.met for g in guards(r)) and r.shared_root.change_ci[0] >= MIN_GAIN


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
class _Loaded:
    job: Job
    detector: tracking.Champion
    classifiers: dict[str, Classifier]


def _load(job: Job) -> _Loaded:
    client = MlflowClient()
    return _Loaded(
        job,
        tracking.load_version(client, DETECTOR, cache=job.cache),
        {
            v: load_labeler(client, v, cache=job.cache).classifier
            for v in {job.baseline.classifier, job.candidate.classifier}
        },
    )


_worker: _Loaded  # set once per worker process, by `_start`


def _start(job: Job) -> None:
    global _worker
    _worker = _load(job)


@dataclass(frozen=True)
class SeedScore:
    graded: Graded
    earlier: pooled_bars.ScheduleBars  # Milestone 11's bars
    fingerprint: str  # the schedule's


def _score_seed(seed: int) -> tuple[SeedScore, float]:
    scored = score(_worker, seed)
    return scored, process.check_budget(EXPERIMENT, detectors.load_config().memory_budget_mib)


def score(loaded: _Loaded, seed: int) -> SeedScore:
    """`seed`'s schedule scored by the detector, correlated and labeled by both arms, graded.
    ValueError if the detector was packaged with other features."""
    job, split = loaded.job, splits.Split.VALIDATION
    days = list(data_prep.require_processed_days(job.data_dir, split))
    with injector.validation_seed(seed):
        truth = ground_truth.built(job.data_dir, split)
        scored = offline.features_for(job.data_dir, days, inject=True)
        validation_report.require_packaged_with(loaded.detector, scored.reference)
        _, found = tune.tuned_alarms(loaded.detector.package.tuned, scored.frame)
        context = correlation_report.context_for(job.data_dir, days, scored.reference)
    if not truth.fingerprint == scored.fault_schedule == context.fault_schedule:
        raise ValueError(f"seed {seed}: the schedule changed while scoring")
    messages = correlation_report.messages(
        found,
        run=correlation_report.offline_run(split),
        detector=alarms.model_version(tracking.MODEL, DETECTOR),
    )

    index = context.inputs.index
    outcomes = metrics.evaluate(
        found, truth.faults, days=days, index=index, gaps=report.gaps(scored.frame)
    ).outcomes

    def run_arm(arm: Arm) -> tuple[ArmResult, pooled_bars.ArmBars]:
        inputs = replace(context.inputs, settings=arm.settings)
        incidents = correlate(messages, inputs, until=correlation_report.last_interval(days))
        rows = labels.incident_frame(incidents, replace(context, inputs=inputs), truth.faults)
        predicted = loaded.classifiers[arm.classifier].predict(rows)
        category = predicted.select(columns.KEY, columns.CATEGORY).iter_rows()
        mesh = mesh_bars.measure(outcomes, incidents, truth.faults, days=days, index=index)
        earlier = pooled_bars.ArmBars(mesh, labels.mislabels(rows, predicted))
        return ArmResult(incidents, dict(category)), earlier

    (base, base_bars), (cand, cand_bars) = run_arm(job.baseline), run_arm(job.candidate)
    return SeedScore(
        grade(seed, len(days), truth.faults, base, cand),
        pooled_bars.ScheduleBars(seed, outcomes, tuple(truth.faults), base_bars, cand_bars),
        truth.fingerprint,
    )


@dataclass(frozen=True)
class Scored:
    seeds: list[SeedScore]
    peak_rss_mib: float  # the largest worker's


def score_all(job: Job, seeds: Sequence[int], workers: int) -> Scored:
    """Every seed's schedule, in seed order, over `workers` processes."""
    # Downloads each model once, before the workers share the copies. Loading a model puts the
    # source it was saved with first on `sys.path`, which a spawned worker inherits: undone, or the
    # workers would import that source, by chance of the load order, instead of this repo's.
    path = list(sys.path)
    _load(job)
    sys.path[:] = path
    # Read by polars when a worker imports it: the workers share the cores.
    os.environ["POLARS_MAX_THREADS"] = str(max(1, (os.cpu_count() or 1) // workers))
    done, peaks = [], []
    with ProcessPoolExecutor(
        workers, multiprocessing.get_context("spawn"), initializer=_start, initargs=(job,)
    ) as pool:
        for scored, peak in pool.map(_score_seed, seeds):
            done.append(scored)
            peaks.append(peak)
            if len(done) % 20 == 0:
                log.info("%d of %d schedules", len(done), len(seeds))
    return Scored(done, max(peaks))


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


def render(
    r: Result, provenance: Mapping[str, str], earlier: Sequence[pooled_bars.ScheduleBars]
) -> str:
    return "\n".join(
        [
            "# Two-fault incidents on many schedules (Milestone 13)",
            "",
            *(f"- {k}: {v}" for k, v in provenance.items()),
            "",
            "Faults, schedules and topology are SYNTHETIC; load / latency / drop KPIs are MODELED. "
            "Every schedule shares the same traffic days, on which the models were tuned: the "
            "intervals cover the draw of faults only, and the rates are optimistic.",
            "",
            *bar_table(bars(r)),
            "",
            f"Keep rule (every guard holds, shared faults gain >= {MIN_GAIN * 100:.0f} points at "
            f"the interval's lower end): **{'met' if keep(r) else 'not met'}**.",
            "",
            f"Reported, no bar: shared faults labeled right {_change(r.shared_labeled)}.",
            *_type_table("Shared faults", r.shared),
            *_type_table("Single faults", r.single),
            *pooled_bars.render(earlier),
            "",
        ]
    )


def _type_table(title: str, by_type: Mapping[str, Pair]) -> list[str]:
    rows = [*by_type.items(), ("**overall**", _total(by_type))]
    return [
        "",
        f"## {title} (baseline -> candidate)",
        "",
        "| Fault type | Faults | Root #1 | Matched by 2+ incidents | Labeled right |",
        "|---|---:|---:|---:|---:|",
        *(
            f"| {t} | {p.baseline.faults} | {p.baseline.root_first} -> {p.candidate.root_first} "
            f"| {p.baseline.spread} -> {p.candidate.spread} "
            f"| {p.baseline.labeled} -> {p.candidate.labeled} |"
            for t, p in rows
        ),
    ]


def mlflow_metrics(r: Result) -> dict[str, float]:
    named = {
        "shared.root_first": r.shared_root,
        "shared.labeled": r.shared_labeled,
        "single.root_first": r.single_root,
        "single.spread": r.single_spread,
        "single.labeled": r.single_labeled,
        "false_per_day": r.false_per_day,
    }
    out = {"keep": float(keep(r))}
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
    role, seeds = ("judgment", JUDGMENT) if judgment else ("development", DEVELOPMENT)
    code = tracking.code_version()
    with tempfile.TemporaryDirectory() as cache:
        job = Job(
            data_dir,
            Path(cache),
            baseline=Arm(load_settings().model_copy(update={"split": False}), BASELINE_CLASSIFIER),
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
                [s.earlier for s in scored.seeds],
            )
            mlflow.log_metrics({**mlflow_metrics(result), "peak_rss_mib": scored.peak_rss_mib})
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
