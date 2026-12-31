"""`evaluation.pooled_bars` against a hand count: `test_mesh_bars`' schedule, repeated."""

from __future__ import annotations

from evaluation import labels, mesh_bars, pooled_bars
from evaluation.mesh_bars import Bar
from tests.correlation.conftest import MESH
from tests.evaluation.conftest import DAY, labeled_incidents, labeler_output
from tests.evaluation.test_mesh_bars import FAULTS, INCIDENTS, OUTCOMES

TRUTH = ["cell_outage"] * 5 + ["no_fault"]


def earlier(seed: int) -> pooled_bars.ScheduleBars:
    """One schedule: the baseline labels 1 of 5 cell outages wrong, the candidate none; both
    label the false incident as a fault. The candidate has lost incident B."""

    def arm(wrong: int, incidents: tuple[mesh_bars.Correlated, ...]) -> pooled_bars.ArmBars:
        said = ["link_cut"] * wrong + ["cell_outage"] * (6 - wrong)
        return pooled_bars.ArmBars(
            mesh_bars.measure(OUTCOMES, incidents, FAULTS, days=[DAY], index=MESH),
            labels.mislabels(labeled_incidents(TRUTH), labeler_output(said)),
        )

    lost = tuple(c for c in INCIDENTS if c.incident.incident_id != "INC-B")
    return pooled_bars.ScheduleBars(seed, OUTCOMES, FAULTS, arm(1, INCIDENTS), arm(0, lost))


def _by_name(bars: list[Bar]) -> dict[str, tuple[str, bool | None]]:
    return {b.name: (b.measured, b.met) for b in bars}


def test_the_detector_s_faults_are_pooled_though_their_ids_repeat() -> None:
    got = _by_name(pooled_bars.detector_bars([earlier(1), earlier(2), earlier(3)]))
    assert got["Detection, isolated"] == ("6/6 (100.0%)", True)
    assert got["Detection, isolated + degraded"] == ("6/9 (66.7%)", False)
    assert "3/3 detected" in got["KM delay from full effect, site_power"][0]
    assert got["KM delay from full effect, congestion"][1] is False  # never caught


def test_each_arm_s_incidents_are_added_up() -> None:
    both = [earlier(1), earlier(2)]
    base = _by_name(pooled_bars.incident_bars([s.baseline for s in both]))
    cand = _by_name(pooled_bars.incident_bars([s.candidate for s in both]))
    assert base["Root #1, isolated"] == ("2/4 (50.0%)", False)
    assert cand["Root #1, isolated"] == ("2/2 (100.0%)", True)
    assert base["Compound: both links in the top 3"] == ("2/2 (100.0%)", True)
    assert cand["Compound: both links in the top 3"] == ("0/2 (0.0%)", False)
    assert base["False incidents per day"] == ("1.00 (2 in 2 days)", True)
    assert base["No incident, no-impact faults"] == ("2/4 (50.0%)", False)
    # 5 a schedule would be pooled with others; 10 over both are judged alone.
    assert base["Mislabels, cell_outage"] == ("2/10 (20.0%)", False)
    assert cand["Mislabels, cell_outage"] == ("0/10 (0.0%)", True)
    assert cand["Mislabels, pooled (no_fault)"][0].startswith("2/2 (100.0%)")
