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
from evaluation import labels, m11_bars, mesh_bars, metrics
from evaluation.ground_truth import Fault
from evaluation.mesh_bars import Bar, MeshBars, bar_table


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
    return [
        *mesh_bars.detection_bars([s.baseline.mesh for s in schedules]),
        *m11_bars.delay_bars(m11_bars.delay_by_type(outcomes, faults)),
    ]


def incident_bars(arms: Sequence[ArmBars]) -> list[Bar]:
    """What one arm's incidents decide."""
    return [
        *mesh_bars.incident_bars([a.mesh for a in arms]),
        *m11_bars.mislabel_bars(pooled_mislabels([a.mislabels for a in arms])),
    ]


def pooled_mislabels(each: Sequence[labels.Mislabels]) -> labels.Mislabels:
    """The counts of several schedules' incidents, added up."""
    none = labels.Rate(0, 0)
    return labels.Mislabels(
        sum((m.overall for m in each), none),
        {c: sum((m.by_category[c] for m in each), none) for c in load_domain().faults},
        sum(m.unclear for m in each),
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
