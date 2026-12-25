"""`evaluation.mesh_bars` against a hand count: impact and no-impact faults on DAY, the
champion's outcomes for them, and four incidents (`tests/evaluation/conftest.py`)."""

from __future__ import annotations

from evaluation import mesh_bars
from evaluation.ground_truth import Fault
from evaluation.metrics import FaultOutcome
from producer.injector import Impact
from tests.correlation.conftest import MESH
from tests.evaluation.conftest import DAY, correlated, fault, t


def _link_cut(
    fid: str, cells: tuple[str, ...], start: int, impact: Impact, second: str | None
) -> Fault:
    return Fault(fid, "link_cut", cells, t(start), t(start + 6), "LNK-1", "Link", impact, second)


FAULTS = (
    fault("I1", "site_power", ("CELL-1-1", "CELL-1-2"), 0, 6, impact=Impact.ISOLATED),
    _link_cut("I2", ("CELL-1-1", "CELL-2-1"), 40, Impact.ISOLATED, "LNK-2"),  # compound
    fault("D1", "congestion", ("CELL-3-1",), 80, 86, impact=Impact.DEGRADED),
    _link_cut("N1", ("CELL-2-1",), 120, Impact.NONE, None),  # a small reroute, no impact
    _link_cut("N2", (), 130, Impact.NONE, None),  # rerouted around: no cell at all
)
OUTCOMES = (
    FaultOutcome("I1", "site_power", observable=True, detected=True, time=1),
    FaultOutcome("I2", "link_cut", observable=True, detected=True, time=0),
    FaultOutcome("D1", "congestion", observable=True, detected=False, time=6),
    FaultOutcome("N1", "link_cut", observable=True, detected=True, time=1),
)
INCIDENTS = (
    correlated("A", ("CELL-1-1", "CELL-1-2"), 4, (1, 5), ("SITE-1", "AGG-1")),  # I1: #1
    correlated("B", ("CELL-1-1", "CELL-2-1"), 3, (40, 45), ("AGG-1", "LNK-1+LNK-2")),  # I2
    correlated("C", ("CELL-2-1",), 2, (121, 123), ("SITE-2",)),  # only the no-impact N1
    correlated("E", ("CELL-3-1",), 1, (100, 101), ("SITE-3",)),  # no fault: false
)


def _bars() -> mesh_bars.MeshBars:
    return mesh_bars.measure(OUTCOMES, INCIDENTS, FAULTS, days=[DAY], index=MESH)


def test_every_number_matches_the_hand_count() -> None:
    m = _bars()
    det = {k: (s.detected, s.observable) for k, s in m.detection.items()}
    assert det == {"isolated": (2, 2), "degraded": (0, 1), "combined": (2, 3)}  # N1 apart
    assert list(m.by_type) == [
        ("congestion", "degraded"),
        ("link_cut", "isolated"),
        ("site_power", "isolated"),
    ]
    assert (m.no_impact, m.no_impact_quiet) == (2, 1)  # N2 quiet; N1 matched by C
    assert m.no_impact_incidents == (("INC-C", "N1"),)
    assert m.false_by_day == {DAY: 1}  # E
    assert m.only_no_impact_by_day == {DAY: 1}  # C: in neither rate
    # B: the pair is #2 (strict), but its #1 AGG-1 is a twin on MESH: both cut off SITE-1 only
    assert m.root == {
        "isolated": mesh_bars.RootCounts(multi_cell=2, first=1, top2=2, first_or_twin=2),
        "degraded": mesh_bars.RootCounts(),
    }
    assert (m.compound, m.compound_top) == (1, 1)  # B holds LNK-1 and LNK-2 in its top 3


def test_each_bar_says_met_not_met_or_nothing_to_measure() -> None:
    met = {b.name: b.met for b in _bars().bars()}
    assert met == {
        "Detection, isolated": True,
        "Detection, isolated + degraded": False,  # 2/3
        "KM delay, isolated": True,  # median 0
        "KM delay, degraded": None,  # never falls to one half
        "No incident, no-impact faults": False,  # 1/2
        "False incidents per day": True,  # 1.00
        "Root #1, isolated": False,  # 1/2
        "Root #1, degraded": None,  # no multi-cell incident
        "Compound: both links in the top 3": True,
        "Mislabels, impact faults": None,  # its own report
    }


def test_render_prints_each_denominator_and_the_comparability_warning() -> None:
    md = "\n".join(mesh_bars.render(_bars()))
    assert "**not comparable**" in md
    assert "| Detection, isolated + degraded | >= 70% | 2/3 (" in md
    assert "| No incident, no-impact faults | >= 90% | 1/2 (" in md
    assert "INC-C (N1)" in md


def test_mlflow_metrics_keep_impact_and_no_impact_apart() -> None:
    got = mesh_bars.mlflow_metrics(_bars())
    assert got["m10.detection.combined.observable"] == 3.0
    assert (got["m10.no_impact"], got["m10.no_impact_quiet"]) == (2.0, 1.0)
    assert (got["m10.false_per_day"], got["m10.only_no_impact_per_day"]) == (1.0, 1.0)
    assert got["m10.root.isolated.top2"] == 2.0
    assert "m10.delay.degraded" not in got  # not reached
