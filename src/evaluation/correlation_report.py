"""Milestone 3 correlation report: the correlator's incidents on the champion's validation
alarms, graded against the SYNTHETIC ground truth (milestone 3, step 4; specs/09-evals.md).

    python -m evaluation.correlation_report [--data-dir data]
    make correlation-report

The champion's alarms on the validation weeks (`validation_report.champion_scored`, the same ones
the promotion gate judged) become `common.alarms` messages under one offline run (stamped as the
streaming job stamps them, `scoring.stamp`) and go through the correlator
(`correlation.pipeline.correlate`) with evidence built once from the same injected telemetry and
the champion's fitted baseline. Incidents are matched to faults with the M2 rule
(`metrics.matches`: a shared cell, overlap +- 1 interval). Reported, overall and per fault type
(the type of the fault an incident is graded against; false incidents belong to none):
- **root #1 rate** on multi-cell incidents: incidents matching a fault that affects >= 2 cells,
  graded against the matched fault sharing the most cells (then the lower fault ID); right if
  the #1 candidate is that fault's `root_node`. Also #1-or-#2;
- **compression**, alarms / incidents;
- **false incidents per day** with the correlator's incidents, next to the provisional M2
  grouping's figure for the same alarms;
- **merge rate** (matched incidents matching 2+ faults) and **split rate** (matched faults
  matched by 2+ incidents; faults with onset in the measured days).
Every misranked multi-cell incident is diagnosed (Step 5): merge, split, missed (detection), or
scoring, with the true root's rank and each candidate's predicate results (`misranks.csv`).
One run in the MLflow experiment `detector-evaluation` (role `correlation-report`). Validation
days only (Rule 7); tuning and reporting share them, so the numbers are optimistic until M6.
"""

from __future__ import annotations

import argparse
import dataclasses
import logging
import sys
from collections import Counter
from collections.abc import Sequence
from dataclasses import astuple, dataclass
from datetime import date, datetime
from enum import StrEnum
from pathlib import Path

import mlflow
import polars as pl

from common import alarms, process, splits
from common.alarms import AlarmMessage
from common.domain import load_domain
from common.reports import FieldReport
from common.telemetry import INTERVAL
from correlation import evidence
from correlation.config import Settings, correlator_version, load_settings
from correlation.pipeline import Correlated, correlate
from correlation.rank import Candidate, Inputs
from evaluation import ground_truth, m11_bars, mesh_bars, metrics, report, validation_report
from evaluation.ground_truth import Fault
from models import cli, detectors, tracking
from producer import injector, milan, replay, topology
from streaming import features, scoring

log = logging.getLogger("evaluation.correlation_report")

ROLE = "correlation-report"


def offline_run(split: splits.Split) -> str:
    """The replay run ID a split's offline alarms are stamped with (in alarm and incident IDs)."""
    return f"{split}-offline"


def last_interval(days: Sequence[date]) -> datetime:
    """The last interval of consecutive local `days`: the data time an offline run reaches."""
    return milan.window(days)[1] - INTERVAL


RUN = offline_run(splits.Split.VALIDATION)  # the report's run
SEVERAL = 2  # a multi-cell fault, a merge (faults per incident), a split (incidents per fault)


def messages(alarm_rows: pl.DataFrame, *, run: str, detector: str) -> list[AlarmMessage]:
    """`detectors.alarms` rows of replay run `run` as messages, stamped as the job stamps them."""
    stamped = scoring.stamp(alarm_rows, run, detector)
    return [AlarmMessage.model_validate(r) for r in stamped.iter_rows(named=True)]


@dataclass(frozen=True)
class Counts:
    """One row of the report: matched incidents graded to it, and its matched faults."""

    incidents: int = 0  # matched incidents
    alarms: int = 0  # in those incidents
    merges: int = 0  # of those, matching 2+ faults
    multi_cell: int = 0  # of those, graded against a fault on >= 2 cells
    root_first: int = 0  # of those, #1 candidate = the fault's root node
    root_top2: int = 0  # of those, the root node is #1 or #2
    faults: int = 0  # faults (onset in the days) matched by >= 1 incident
    splits: int = 0  # of those, matched by 2+ incidents
    multi_faults: int = 0  # of those, on >= 2 cells
    multi_faults_first: int = 0  # of those, every matching incident ranks the root #1

    def __add__(self, other: Counts) -> Counts:
        return Counts(*(a + b for a, b in zip(astuple(self), astuple(other), strict=True)))

    def rates(self) -> dict[str, float | None]:
        """The row's rates (None: nothing to divide by), as the report and MLflow name them."""
        return {
            "matched_compression": _rate(self.alarms, self.incidents),
            "root_first_rate": _rate(self.root_first, self.multi_cell),
            "root_top2_rate": _rate(self.root_top2, self.multi_cell),
            "merge_rate": _rate(self.merges, self.incidents),
            "split_rate": _rate(self.splits, self.faults),
            # Per fault, not per incident: splitting a fault cannot add right answers.
            "fault_root_first_rate": _rate(self.multi_faults_first, self.multi_faults),
        }


def _rate(part: int, whole: int) -> float | None:
    return part / whole if whole else None


class Cause(StrEnum):
    """Why a multi-cell incident's #1 candidate is not its fault's root (Step 5)."""

    MERGE = "merge"  # grouping: the incident also matched another fault
    SPLIT = "split"  # grouping: some of the fault's cells are in another incident
    MISSED = "missed"  # detection: some of the fault's cells are in no incident
    SCORING = "scoring"  # the fault's cells are all there; the ranking chose another node


@dataclass(frozen=True)
class Misrank:
    """One multi-cell incident whose #1 candidate is not the graded fault's root node."""

    incident_id: str
    fault_id: str
    fault_type: str
    cause: Cause
    true_root: str
    true_level: str
    true_rank: int | None  # 1-based position among the candidates; None: not a candidate
    top: str
    top_level: str
    top_signature: str | None
    # The fault is matched by 2+ incidents; also true for a scoring misrank whose incident holds
    # every cell while another incident holds some of them again (cause = the ranking's fault).
    split: bool
    predicates: str  # each candidate's signature matches, coverage, purity, score (`_predicates`)


@dataclass(frozen=True)
class CorrelationResult:
    days: tuple[date, ...]
    alarms: int  # every alarm correlated
    incidents: int  # every incident, false ones included
    false_incidents: int
    overall: Counts
    by_type: dict[str, Counts]  # every real fault type, sorted by name
    misranks: tuple[Misrank, ...]  # in incident order
    unclear: int = 0  # matched, but faults of different types fit equally well: in no row
    no_cause: int = 0  # matched, but no alarm falls on a fault: in no row

    @property
    def compression(self) -> float | None:
        return _rate(self.alarms, self.incidents)

    @property
    def false_per_day(self) -> float:
        return self.false_incidents / len(self.days)


def measure(
    correlated: Sequence[Correlated], faults: Sequence[Fault], *, days: Sequence[date]
) -> CorrelationResult:
    """Grade `correlated` against the ground truth `faults` over consecutive local `days`."""
    start, end = milan.window(days)
    rows = {t: Counts() for t in load_domain().real_faults()}
    matched = [(c, metrics.matched_faults(c.incident, faults)) for c in correlated]
    grades = [(c, found, metrics.grade(c.incident, found)) for c, found in matched if found]
    graded = [(c, found, g.fault) for c, found, g in grades if g.fault is not None]
    for c, found, fault in graded:
        rows[fault.fault_type] += _incident_counts(c, fault, merge=len(found) >= SEVERAL)
    hits = Counter(f.fault_id for _, found in matched for f in found)
    held: dict[str, set[str]] = {}  # fault -> the cells its matching incidents hold
    for c, found in matched:
        for f in found:
            held.setdefault(f.fault_id, set()).update(c.incident.affected_cells)
    for f in faults:
        if start <= f.onset < end and hits[f.fault_id]:
            rows[f.fault_type] += _fault_counts(f, matched, splits=hits[f.fault_id] >= SEVERAL)
    diagnosed = (_misrank(c, found, fault, hits=hits, held=held) for c, found, fault in graded)
    return CorrelationResult(
        days=tuple(days),
        alarms=sum(len(c.incident.alarm_ids) for c in correlated),
        incidents=len(correlated),
        false_incidents=sum(not found for _, found in matched),
        unclear=sum(g.unclear for *_, g in grades),
        no_cause=sum(g.fault is None and not g.unclear for *_, g in grades),
        overall=sum(rows.values(), Counts()),
        by_type=rows,
        misranks=tuple(m for m in diagnosed if m is not None),
    )


def _incident_counts(c: Correlated, graded: Fault, *, merge: bool) -> Counts:
    rank = graded.rank_in(c.ranking.candidates)
    multi = len(graded.cells) >= SEVERAL
    return Counts(
        incidents=1,
        alarms=len(c.incident.alarm_ids),
        merges=int(merge),
        multi_cell=int(multi),
        root_first=int(multi and rank == 1),
        root_top2=int(multi and rank in (1, 2)),
    )


def _fault_counts(
    f: Fault, matched: Sequence[tuple[Correlated, Sequence[Fault]]], *, splits: bool
) -> Counts:
    """A matched fault's row: one fault, maybe split, and, on >= 2 cells, whether every
    incident matching it ranks its root #1."""
    multi = len(f.cells) >= SEVERAL
    first = all(f.rank_in(c.ranking.candidates) == 1 for c, found in matched if f in found)
    return Counts(
        faults=1,
        splits=int(splits),
        multi_faults=int(multi),
        multi_faults_first=int(multi and first),
    )


def _misrank(
    c: Correlated,
    found: Sequence[Fault],
    graded: Fault,
    *,
    hits: Counter[str],
    held: dict[str, set[str]],
) -> Misrank | None:
    """The diagnosis of a misranked multi-cell incident; None if it is not one. `hits`: how many
    incidents match each fault; `held`: the cells they hold. A merge is named first, even with
    all of the fault's cells present: the other fault's cells raise the candidates' common
    ancestor, so grouping changed what could rank first."""
    top = c.ranking.root
    rank = graded.rank_in(c.ranking.candidates)
    if len(graded.cells) < SEVERAL or rank == 1:
        return None
    missing = set(graded.cells) - set(c.incident.affected_cells)
    if len(found) >= SEVERAL:
        cause = Cause.MERGE
    elif missing & held[graded.fault_id]:  # another incident holds some of them
        cause = Cause.SPLIT
    elif missing:
        cause = Cause.MISSED
    else:
        cause = Cause.SCORING
    return Misrank(
        incident_id=c.incident.incident_id,
        fault_id=graded.fault_id,
        fault_type=graded.fault_type,
        cause=cause,
        true_root="+".join(sorted(graded.failed)),
        true_level=graded.root_level,
        true_rank=rank,
        top="+".join(top.failed),
        top_level=top.level,
        top_signature=top.signature,
        split=hits[graded.fault_id] >= SEVERAL,
        predicates="; ".join(_predicates(x) for x in c.ranking.candidates),
    )


def _predicates(x: Candidate) -> str:
    """`node: fault=match, ...; coverage; purity -> score` for one candidate."""
    sigs = ", ".join(f"{f}={m:.2f}" for f, m in x.matches) or "no signature applies"
    terms = f"coverage {x.coverage:.2f}; purity {x.purity:.2f} -> {x.score:.2f}"
    return f"{'+'.join(x.failed)}: {sigs}; {terms}"


TITLE = "# Milestone 3 correlation report: incidents and root ranking (validation)"


def render(
    result: CorrelationResult,
    provenance: dict[str, str],
    *,
    m2_false_per_day: float,
    title: str = TITLE,
) -> str:
    """The report as Markdown: provenance, headline numbers, one row per fault type."""
    d = result.days
    lines = [
        title,
        "",
        *(f"- {k}: {v}" for k, v in provenance.items()),
        "",
        f"Days measured: {d[0]} .. {d[-1]} ({len(d)} days). Faults and topology are SYNTHETIC; "
        "load / latency / drop KPIs are MODELED.",
        "",
        f"- Alarms: {result.alarms}; incidents: {result.incidents}; compression "
        f"{report.num(result.compression)} alarms per incident.",
        f"- False incidents: {result.false_incidents} ({result.false_per_day:.2f} per day; the "
        f"provisional M2 grouping of the same alarms: {m2_false_per_day:.2f} per day).",
        f"- Matched but graded against no fault: {result.unclear} unclear (faults of different "
        f"types fit equally well), {result.no_cause} with no alarm on a fault.",
        "",
        "Rates: root #1 and #1-2 of multi-cell incidents; merges of matched incidents; splits of "
        "matched faults; matched compression = alarms / incidents of the row (false incidents "
        "left out); faults root #1 = matched multi-cell faults whose every incident ranks the root "
        "#1. A row is the type of the fault an incident is graded against.",
        "",
        "| Fault type | Incidents | Matched compression | Multi-cell | Root #1 | Root #1-2 "
        "| Merges | Faults matched | Splits | Multi-cell faults | Faults root #1 |",
        "|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|",
    ]
    for name, c in [*result.by_type.items(), ("**overall**", result.overall)]:
        r = c.rates()
        lines.append(
            f"| {name} | {c.incidents} | {report.num(r['matched_compression'])} | {c.multi_cell} "
            f"| {report.pct(r['root_first_rate'])} | {report.pct(r['root_top2_rate'])} "
            f"| {report.pct(r['merge_rate'])} | {c.faults} | {report.pct(r['split_rate'])} "
            f"| {c.multi_faults} | {report.pct(r['fault_root_first_rate'])} |"
        )
    return "\n".join([*lines, "", *_misrank_lines(result.misranks)]) + "\n"


def _misrank_lines(misranks: Sequence[Misrank]) -> list[str]:
    """The diagnosis: counts per cause, then one row per misranked multi-cell incident."""
    causes = Counter(m.cause for m in misranks)
    return [
        "## Misranked multi-cell incidents",
        "",
        "Cause: merge (also matched another fault), split (some of the fault's cells in another "
        "incident), missed (some in no incident: detection), scoring (all its cells, another "
        "node ranked first). "
        + ", ".join(f"{c}: {causes[c]}" for c in Cause)
        + f"; total {len(misranks)}.",
        "",
        "| Incident | Fault | Type | Cause | True root (rank) | #1 (signature) | Fault split |",
        "|---|---|---|---|---|---|---|",
        *(
            f"| {m.incident_id} | {m.fault_id} | {m.fault_type} | {m.cause} "
            f"| {m.true_root} {m.true_level} ({m.true_rank or 'not a candidate'}) "
            f"| {m.top} {m.top_level} ({m.top_signature or 'none'}) "
            f"| {'yes' if m.split else 'no'} |"
            for m in misranks
        ),
    ]


def misranks_csv(result: CorrelationResult) -> str:
    """Every misranked multi-cell incident with each candidate's predicate results."""
    return report.rows_csv(result.misranks, Misrank)


def mlflow_metrics(result: CorrelationResult) -> dict[str, float]:
    out = {
        "correlation.alarms": float(result.alarms),
        "correlation.incidents": float(result.incidents),
        "correlation.false_per_day": result.false_per_day,
    }
    if result.compression is not None:  # every incident's alarms, false ones included
        out["correlation.compression"] = result.compression
    for name, c in [("overall", result.overall), *result.by_type.items()]:
        out |= {f"correlation.{name}.{k}": v for k, v in c.rates().items() if v is not None}
        out[f"correlation.{name}.multi_cell"] = float(c.multi_cell)
    return out


@dataclass(frozen=True)
class Prepared:
    """What correlating the champion's validation alarms needs, whatever the settings: built
    once (`prepare`), then correlated and graded per settings (`correlated_with`)."""

    champion_version: str
    fault_schedule: str
    promoted_schedule: str  # the champion's; another than `fault_schedule` on the mesh (M10)
    snapshot: str
    days: tuple[date, ...]
    m2_false_per_day: float  # the provisional M2 grouping of the same alarms
    messages: tuple[AlarmMessage, ...]
    faults: tuple[Fault, ...]
    outcomes: tuple[metrics.FaultOutcome, ...]  # the champion's detection, per fault
    sources: dict[str, str]  # what the schedule was made from (`ground_truth.made_from`)
    inputs: Inputs  # with the current settings; `correlated_with` swaps them


def prepare(data_dir: Path) -> Prepared:
    """Score the champion, read the ground truth, build the evidence. Raises ValueError as
    `validation_report.champion_scored`, or if the ground truth changed while scoring."""
    # Milestone 10: detector v1 unchanged on the mesh's new schedule (its bars require it)
    with validation_report.champion_scored(data_dir, new_schedule=True) as champ:
        v, champ_alarms = champ.validation, champ.alarms
        days, reference, snapshot = v.days, v.reference, v.snapshot
        champion_version, schedule, promoted, m2_false, outcomes = (
            champ.version,
            champ.fault_schedule,
            champ.promoted_schedule,
            champ.result.false_per_day,
            champ.result.outcomes,
        )
    del champ, v  # the validation feature frame: only the alarms are needed from here on
    for day in days:
        # A second, explicit Rule 7 guard: `tune.load_validation` already took only validation
        # days, but correlator tuning (Step 6) must never see others either.
        splits.require(day, splits.Split.VALIDATION)
    truth = ground_truth.read(data_dir, splits.Split.VALIDATION)
    if truth.fingerprint != schedule:
        raise ValueError("the ground truth changed while scoring: run again")
    inputs = context_for(data_dir, days, reference).inputs
    detector = alarms.model_version(tracking.MODEL, champion_version)
    return Prepared(
        champion_version=champion_version,
        fault_schedule=schedule,
        promoted_schedule=promoted,
        snapshot=snapshot,
        days=tuple(days),
        m2_false_per_day=m2_false,
        messages=tuple(messages(champ_alarms, run=RUN, detector=detector)),
        faults=truth.faults,
        outcomes=outcomes,
        sources=ground_truth.made_from(data_dir, splits.Split.VALIDATION),
        inputs=inputs,
    )


@dataclass(frozen=True)
class Context:
    """What the correlator and the classifier see for some days, besides the alarms."""

    inputs: Inputs  # with the current settings
    field_reports: tuple[FieldReport, ...]  # SYNTHETIC
    fault_schedule: str | None  # the injected schedule's fingerprint


def context_for(
    data_dir: Path, days: list[date], reference: features.Reference, *, final_eval: bool = False
) -> Context:
    """`days`' injected telemetry as the correlator's inputs (evidence against `reference`, the
    change log), with the field reports. A second build of the telemetry after scoring: the
    feature frame no longer has raw KPIs, and keeping the raw rows in it would cost every
    scoring run the memory; the raw rows are dropped on return. Test days need `final_eval`."""
    telemetry = replay.telemetry_for(data_dir, days, inject=True, final_eval=final_eval)
    return Context(
        inputs=Inputs(
            index=topology.load_index(data_dir / "processed"),
            evidence=evidence.frame(telemetry.rows, reference, features.load_config()),
            changes=tuple(telemetry.change_events),
            settings=load_settings(),
            power=telemetry.power_events,
        ),
        field_reports=telemetry.field_reports,
        fault_schedule=telemetry.schedule_fingerprint,
    )


def incidents_with(p: Prepared, settings: Settings) -> list[Correlated]:
    """`p`'s alarms correlated with `settings`."""
    inputs = dataclasses.replace(p.inputs, settings=settings)
    return correlate(p.messages, inputs, until=last_interval(p.days))


def correlated_with(p: Prepared, settings: Settings) -> CorrelationResult:
    """`p`'s alarms correlated with `settings` and graded."""
    return measure(incidents_with(p, settings), p.faults, days=p.days)


def provenance(p: Prepared) -> dict[str, str]:
    return {
        "Split": f"{report.VALIDATION_SPLIT}, {ground_truth.schedule_name()} schedule",
        "Fault schedule": f"SYNTHETIC, fingerprint {p.fault_schedule[:8]}",
        **{f"Made from: {k}": v[:8] for k, v in sorted(p.sources.items())},
        "Champion": f"{tracking.MODEL} v{p.champion_version}, promoted on fault schedule "
        f"{p.promoted_schedule[:8]}"
        + ("" if p.promoted_schedule == p.fault_schedule else ", scored unchanged on this one"),
        "Code": tracking.code_version(),
    }


def run_tags(p: Prepared, role: str) -> dict[str, str]:
    """The MLflow tags of a run on `p` (this report, or tuning)."""
    return {
        **tracking.validation_tags(p.snapshot, p.fault_schedule),
        **p.sources,
        ground_truth.SCHEDULE_TAG: ground_truth.schedule_name(),
        "role": role,
        "champion_version": p.champion_version,
    }


def run(data_dir: Path) -> str:
    """Correlate the champion's validation alarms with the current settings, grade, log one
    MLflow run; returns the report. Raises ValueError as `prepare`."""
    p = prepare(data_dir)
    settings = p.inputs.settings
    version = correlator_version(settings)
    correlated = incidents_with(p, settings)
    result = measure(correlated, p.faults, days=p.days)
    bars = mesh_bars.measure(p.outcomes, correlated, p.faults, days=p.days, index=p.inputs.index)
    delays = m11_bars.delay_by_type(p.outcomes, p.faults)
    md = render(
        result, {**provenance(p), "Correlator": version}, m2_false_per_day=p.m2_false_per_day
    ) + "\n".join(
        [
            "",
            *mesh_bars.render(bars),
            "",
            *m11_bars.render(
                "Milestone 11 delay bars (per fault type)", m11_bars.delay_bars(delays)
            ),
            "",
        ]
    )
    peak = process.check_budget(ROLE, detectors.load_config().memory_budget_mib)
    with tracking.start_run(report.EXPERIMENT, run_name=ROLE):
        mlflow.set_tags({**run_tags(p, ROLE), "grouping": version})
        mlflow.log_param("correlation", settings.model_dump_json())
        mlflow.log_metrics(
            {
                **mlflow_metrics(result),
                **mesh_bars.mlflow_metrics(bars),
                **m11_bars.delay_metrics(delays),
                "m2.false_per_day": p.m2_false_per_day,
                "peak_rss_mib": peak,
            }
        )
        mlflow.log_text(md, "report.md")
        mlflow.log_text(misranks_csv(result), "misranks.csv")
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
