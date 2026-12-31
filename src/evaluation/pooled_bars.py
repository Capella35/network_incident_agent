"""Milestone 11's bars pooled over many fault schedules, for `evaluation.many_schedules`
(reported beside Milestone 13's bar and guards, never part of its keep rule).

Same bars, limits and grading as on one schedule (`mesh_bars`, `m11_bars`); only the counts are
added up, and a delay's Kaplan-Meier median is taken over every schedule's faults. Detection and
delay depend on the detector alone, which both arms share. The rates per incident (root #1,
mislabels) are not paired: splitting changes how many incidents there are. Everything is graded
against SYNTHETIC faults (Rule 6).
"""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass, replace

from common.domain import load_domain
from evaluation import labels, m11_bars, metrics
from evaluation.ground_truth import Fault
from evaluation.mesh_bars import IMPACTS, Bar, MeshBars, bar_table, false_bar, rate_bar


@dataclass(frozen=True)
class ArmBars:
    """One arm on one schedule."""

    mesh: MeshBars
    mislabels: labels.Mislabels


@dataclass(frozen=True)
class ScheduleBars:
    """One schedule: the detector's outcome per fault with onset in the days, its faults, and
    both arms."""

    seed: int
    outcomes: tuple[metrics.FaultOutcome, ...]
    faults: tuple[Fault, ...]
    baseline: ArmBars
    candidate: ArmBars


def detector_bars(schedules: Sequence[ScheduleBars]) -> list[Bar]:
    """Detection by impact and delay per fault type: the same for both arms."""
    # A fault ID is unique within its schedule only.
    outcomes = [
        replace(o, fault_id=f"{s.seed}/{o.fault_id}") for s in schedules for o in s.outcomes
    ]
    faults = [replace(f, fault_id=f"{s.seed}/{f.fault_id}") for s in schedules for f in s.faults]

    def seen(impact: str) -> tuple[int, int]:
        found = [s.baseline.mesh.detection[impact] for s in schedules]
        return sum(d.detected for d in found), sum(d.observable for d in found)

    return [
        rate_bar("Detection, isolated", 0.9, *seen(IMPACTS[0])),
        rate_bar("Detection, isolated + degraded", 0.7, *seen("combined")),
        *m11_bars.delay_bars(m11_bars.delay_by_type(outcomes, faults)),
    ]


def incident_bars(arms: Sequence[ArmBars]) -> list[Bar]:
    """What one arm's incidents decide."""
    mesh = [a.mesh for a in arms]
    return [
        rate_bar(
            "No incident, no-impact faults",
            0.9,
            sum(m.no_impact_quiet for m in mesh),
            sum(m.no_impact for m in mesh),
        ),
        false_bar(
            sum(sum(m.false_by_day.values()) for m in mesh), sum(len(m.false_by_day) for m in mesh)
        ),
        *(
            rate_bar(
                f"Root #1, {i}",
                0.85,
                sum(m.root[i].first for m in mesh),
                sum(m.root[i].multi_cell for m in mesh),
            )
            for i in IMPACTS
        ),
        rate_bar(
            "Compound: both links in the top 3",
            0.7,
            sum(m.compound_top for m in mesh),
            sum(m.compound for m in mesh),
        ),
        *m11_bars.mislabel_bars(_pooled_mislabels([a.mislabels for a in arms])),
    ]


def _pooled_mislabels(each: Sequence[labels.Mislabels]) -> labels.Mislabels:
    def add(rates: Sequence[labels.Rate]) -> labels.Rate:
        return labels.Rate(
            sum(r.wrong for r in rates), sum(r.total for r in rates), sum(r.twin for r in rates)
        )

    return labels.Mislabels(
        add([m.overall for m in each]),
        {c: add([m.by_category[c] for m in each]) for c in load_domain().faults},
    )


def render(schedules: Sequence[ScheduleBars]) -> list[str]:
    """The bars as Markdown lines."""
    return [
        "",
        "## Milestone 11's bars, pooled over the schedules (reported, not part of the keep rule)",
        "",
        "Earlier verdicts, each on its own schedule, do not change. Root #1 and mislabels are per "
        "incident, and splitting changes how many incidents there are: the arms' denominators "
        "differ.",
        "",
        "Detector, the same in both arms:",
        "",
        *bar_table(detector_bars(schedules)),
        "",
        "Baseline:",
        "",
        *bar_table(incident_bars([s.baseline for s in schedules])),
        "",
        "Candidate:",
        "",
        *bar_table(incident_bars([s.candidate for s in schedules])),
    ]
