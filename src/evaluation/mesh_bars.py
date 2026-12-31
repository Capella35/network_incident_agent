"""The Milestone 10 bars (specs/00-overview.md, "Definition of done — Milestone 10"), measured on
the mesh's validation schedule: every line with its own denominator, and faults with impact
`none` never added into a rate of the others (Rule 5; the bars and how each is reported are
fixed there).

From the champion's per-fault detection outcomes (`metrics.FaultOutcome`) and the correlator's
incidents, graded against the SYNTHETIC ground truth (Rule 6):
- **detection** and **KM delay** of impact faults, `isolated` and `degraded` apart, combined,
  and per fault type;
- **no-impact faults** matched by no incident (the incidents matching one are listed);
- **false incidents per day** (matching no fault), and on its own line the incidents matching
  only no-impact faults;
- **root #1** (and #1-2) of multi-cell incidents of impact faults, by impact;
- **compound faults** with both links in some matching incident's top 3.
Mislabels are measured by `make classification-report` (per category, with twins).
"""

from __future__ import annotations

from collections import defaultdict
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import date

from correlation.pipeline import Correlated
from evaluation import metrics, report
from evaluation.ground_truth import Fault
from producer import milan, topology
from producer.injector import Impact

SEVERAL = 2  # a multi-cell fault
MAX_DELAY = 2  # intervals, KM median
MAX_FALSE_PER_DAY = 1.0
COMPOUND_TOP = 3  # both links of a compound fault among this many candidates
IMPACTS = (Impact.ISOLATED, Impact.DEGRADED)  # the faults that matter; `none` is apart


@dataclass(frozen=True)
class Bar:
    """One bar: what it requires and whether it is met (None: nothing to measure yet)."""

    name: str
    required: str
    measured: str
    met: bool | None


@dataclass(frozen=True)
class RootCounts:
    """Multi-cell incidents of impact faults: how many, the true root #1, #1-2 (both strict:
    exactly what failed), and #1 or a twin with the same footprint (informational: the
    telemetry cannot tell twins apart; never counted toward the bar)."""

    multi_cell: int = 0
    first: int = 0
    top2: int = 0
    first_or_twin: int = 0


@dataclass(frozen=True)
class MeshBars:
    detection: dict[str, metrics.Summary]  # isolated, degraded, combined
    by_type: dict[tuple[str, str], metrics.Summary]  # (fault type, impact) -> summary
    no_impact: int  # no-impact faults with onset in the days
    no_impact_quiet: int  # of those, matched by no incident
    no_impact_incidents: tuple[tuple[str, str], ...]  # (incident, fault) matching one
    false_by_day: dict[date, int]  # incidents matching no fault
    only_no_impact_by_day: dict[date, int]  # incidents matching only no-impact faults
    root: dict[str, RootCounts]  # by impact
    compound: int  # compound impact faults with onset in the days
    compound_top: int  # of those, both links in some matching incident's top 3

    def bars(self) -> list[Bar]:
        return [
            *detection_bars([self]),
            *(_delay_bar(f"KM delay, {i}", self.detection[i].delay) for i in IMPACTS),
            *incident_bars([self]),
            Bar(
                "Mislabels, impact faults",
                "<= 10% per category",
                "make classification-report",
                None,
            ),
        ]


def detection_bars(each: Sequence[MeshBars]) -> list[Bar]:
    """The detection bars, the schedules' counts added up."""

    def seen(name: str, floor: float, impact: str) -> Bar:
        found = [m.detection[impact] for m in each]
        return _rate_bar(
            name, floor, sum(d.detected for d in found), sum(d.observable for d in found)
        )

    return [
        seen("Detection, isolated", 0.9, Impact.ISOLATED),
        seen("Detection, isolated + degraded", 0.7, "combined"),
    ]


def incident_bars(each: Sequence[MeshBars]) -> list[Bar]:
    """The bars the incidents decide, the schedules' counts added up."""
    return [
        _rate_bar(
            "No incident, no-impact faults",
            0.9,
            sum(m.no_impact_quiet for m in each),
            sum(m.no_impact for m in each),
        ),
        _false_bar(
            sum(sum(m.false_by_day.values()) for m in each), sum(len(m.false_by_day) for m in each)
        ),
        *(
            _rate_bar(
                f"Root #1, {i}",
                0.85,
                sum(m.root[i].first for m in each),
                sum(m.root[i].multi_cell for m in each),
            )
            for i in IMPACTS
        ),
        _rate_bar(
            "Compound: both links in the top 3",
            0.7,
            sum(m.compound_top for m in each),
            sum(m.compound for m in each),
        ),
    ]


def _rate_bar(name: str, floor: float, part: int, whole: int) -> Bar:
    rate = part / whole if whole else None
    measured = f"{part}/{whole} ({report.pct(rate)})"
    return Bar(name, f">= {floor:.0%}", measured, None if rate is None else rate >= floor)


def _false_bar(incidents: int, days: int) -> Bar:
    rate = incidents / days
    measured = f"{rate:.2f} ({incidents} in {days} days)"
    limit = MAX_FALSE_PER_DAY
    return Bar("False incidents per day", f"<= {limit}", measured, rate <= limit)


def _delay_bar(name: str, m: metrics.Median) -> Bar:
    return Bar(
        name,
        f"<= {MAX_DELAY}",
        report.delay_text(m),
        None if m.value is None else m.value <= MAX_DELAY,
    )


def measure(
    outcomes: Sequence[metrics.FaultOutcome],
    correlated: Sequence[Correlated],
    faults: Sequence[Fault],
    *,
    days: Sequence[date],
    index: topology.Index,
) -> MeshBars:
    """The bars over consecutive local `days`. `outcomes`: the champion's, one per fault with
    onset in the days; `faults`: the split's ground truth."""
    by_id = {f.fault_id: f for f in faults}
    start, end = milan.window(days)
    scored = [f for f in faults if start <= f.onset < end]
    by_impact: dict[str, list[metrics.FaultOutcome]] = defaultdict(list)
    by_type: dict[tuple[str, str], list[metrics.FaultOutcome]] = defaultdict(list)
    for o in outcomes:
        impact = by_id[o.fault_id].impact
        if impact in IMPACTS:
            by_impact[impact].append(o)
            by_impact["combined"].append(o)
            by_type[o.fault_type, impact].append(o)
    detection = {k: metrics.summarize(by_impact[k]) for k in (*IMPACTS, "combined")}
    matched = [(c, metrics.matched_faults(c.incident, faults)) for c in correlated]
    quiet = [f for f in scored if f.impact is Impact.NONE]
    hit = {f.fault_id for _, found in matched for f in found}
    compound = [f for f in scored if f.second_root is not None and f.impact in IMPACTS]
    return MeshBars(
        detection=detection,
        by_type={k: metrics.summarize(v) for k, v in sorted(by_type.items())},
        no_impact=len(quiet),
        no_impact_quiet=sum(f.fault_id not in hit for f in quiet),
        no_impact_incidents=tuple(
            (c.incident.incident_id, f.fault_id)
            for c, found in matched
            for f in found
            if f.impact is Impact.NONE
        ),
        false_by_day=_by_day([c for c, found in matched if not found], days),
        only_no_impact_by_day=_by_day(
            [c for c, found in matched if found and all(f.impact is Impact.NONE for f in found)],
            days,
        ),
        root=_root(matched, index),
        compound=len(compound),
        compound_top=sum(_both_links_top(f, matched) for f in compound),
    )


def _by_day(incidents: Sequence[Correlated], days: Sequence[date]) -> dict[date, int]:
    out = {}
    for d in days:
        lo, hi = milan.window([d])
        out[d] = sum(lo <= c.incident.opened_at < hi for c in incidents)
    return out


def _root(
    matched: Sequence[tuple[Correlated, list[Fault]]], index: topology.Index
) -> dict[str, RootCounts]:
    """Per impact: the multi-cell incidents graded against an impact fault, and how their
    ranking did (`RootCounts`)."""
    out = {str(i): RootCounts() for i in IMPACTS}
    for c, found in matched:
        mattering = [f for f in found if f.impact in IMPACTS]
        if not mattering:
            continue
        graded = metrics.graded_fault(c.incident, mattering)
        if len(graded.cells) < SEVERAL:
            continue
        rank = graded.rank_in(c.ranking.candidates)
        twin = index.lost_cells(frozenset(c.ranking.root.failed)) == index.lost_cells(graded.failed)
        n = out[graded.impact]
        out[graded.impact] = RootCounts(
            n.multi_cell + 1,
            n.first + (rank == 1),
            n.top2 + (rank in (1, 2)),
            n.first_or_twin + (rank == 1 or twin),
        )
    return out


def _both_links_top(f: Fault, matched: Sequence[tuple[Correlated, list[Fault]]]) -> bool:
    """Both of `f`'s links among the failures some matching incident's top 3 name (as a pair,
    or apart)."""
    return any(
        f.failed <= {e for x in c.ranking.candidates[:COMPOUND_TOP] for e in x.failed}
        for c, found in matched
        if f in found
    )


def bar_table(bars: Sequence[Bar]) -> list[str]:
    """Bars as a Markdown table."""
    return [
        "| Bar | Required | Measured | Met |",
        "|---|---|---|---|",
        *(
            f"| {b.name} | {b.required} | {b.measured} | "
            f"{'n/a' if b.met is None else 'yes' if b.met else '**no**'} |"
            for b in bars
        ),
    ]


def render(m: MeshBars) -> list[str]:
    """The bars as Markdown lines, each with its denominator."""
    return [
        "## Milestone 10 bars (mesh, validation)",
        "",
        "Mesh numbers are **not comparable** with the tree's (v1 validation: 41/57 detected at "
        "0.29 false incidents per day): on the mesh some faults are rerouted around and matter "
        "less by design, the schedule is new, and the fault types differ. Impact faults "
        "(`isolated`, `degraded`) and no-impact faults (`none`) are never added into one rate.",
        "",
        *bar_table(m.bars()),
        "",
        "Informational, not a bar: root #1 **or a twin** (a failure with the same footprint, "
        "which the telemetry cannot tell apart: a site's power and its only uplink, an "
        "aggregation node and the two ring links around it): "
        + "; ".join(
            f"{i} {m.root[i].first_or_twin}/{m.root[i].multi_cell}, #1-2 strict "
            f"{m.root[i].top2}/{m.root[i].multi_cell}"
            for i in IMPACTS
        )
        + ".",
        "",
        "Detection per fault type and impact (observable faults):",
        "",
        "| Fault type | Impact | Detected | KM delay |",
        "|---|---|---:|---|",
        *(
            f"| {t} | {i} | {s.detected}/{s.observable} | {report.delay_text(s.delay)} |"
            for (t, i), s in m.by_type.items()
        ),
        "",
        "False incidents per day: "
        + ", ".join(f"{d}: {n}" for d, n in m.false_by_day.items())
        + ". Incidents matching only no-impact faults, per day (counted in neither rate): "
        + ", ".join(f"{d}: {n}" for d, n in m.only_no_impact_by_day.items())
        + ".",
        "",
        "Incidents matching a no-impact fault (listed, never a detection): "
        + (", ".join(f"{i} ({f})" for i, f in m.no_impact_incidents) or "none")
        + ".",
    ]


def mlflow_metrics(m: MeshBars) -> dict[str, float]:
    out = {
        "m10.no_impact": float(m.no_impact),
        "m10.no_impact_quiet": float(m.no_impact_quiet),
        "m10.false_per_day": sum(m.false_by_day.values()) / len(m.false_by_day),
        "m10.only_no_impact_per_day": sum(m.only_no_impact_by_day.values()) / len(m.false_by_day),
        "m10.compound": float(m.compound),
        "m10.compound_top": float(m.compound_top),
    }
    for name, s in m.detection.items():
        out[f"m10.detection.{name}.detected"] = float(s.detected)
        out[f"m10.detection.{name}.observable"] = float(s.observable)
        if s.delay.value is not None:
            out[f"m10.delay.{name}"] = float(s.delay.value)
    for impact, r in m.root.items():
        out |= {
            f"m10.root.{impact}.multi_cell": float(r.multi_cell),
            f"m10.root.{impact}.first": float(r.first),
            f"m10.root.{impact}.top2": float(r.top2),
            f"m10.root.{impact}.first_or_twin": float(r.first_or_twin),
        }
    return out
