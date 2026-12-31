from __future__ import annotations

from dataclasses import replace
from datetime import timedelta

import polars as pl
import pytest

from evaluation import ground_truth, metrics
from evaluation.metrics import FaultOutcome, Median
from producer.injector import Impact
from tests.evaluation.conftest import (
    DAY,
    FAULTS,
    INDEX,
    SLOTS,
    alarms,
    correlated,
    fault,
    gaps,
    t,
)

# --- The hand-checked 1-day fixture (worked out in conftest.py) -------------------------------


@pytest.fixture(scope="module")
def result() -> metrics.Result:
    return metrics.evaluate(alarms(), FAULTS, days=[DAY], index=INDEX, gaps=gaps())


def test_every_fault_outcome_matches_the_hand_check(result: metrics.Result) -> None:
    assert result.outcomes == (
        FaultOutcome("F1", "cell_outage", observable=True, detected=True, time=1),
        FaultOutcome("F2", "site_power", observable=True, detected=True, time=0),
        FaultOutcome("F3", "backhaul", observable=True, detected=True, time=6),
        FaultOutcome("F4", "congestion", observable=True, detected=False, time=4),
        FaultOutcome("F5", "config_push", observable=False, detected=False, time=3),
        FaultOutcome("F6", "congestion", observable=True, detected=True, time=1),
        FaultOutcome("F7", "cell_outage", observable=True, detected=True, time=0),
    )


def test_incidents_and_false_incidents_match_the_hand_check(result: metrics.Result) -> None:
    assert (result.incidents, result.false_incidents, result.false_per_day) == (7, 3, 3.0)
    inc = metrics.incidents(alarms(), INDEX)
    assert inc.select("group", "start", "end").rows() == [
        ("AGG-1", t(11), t(12)),
        ("AGG-1", t(29), t(31)),
        ("AGG-2", t(50), t(51)),
        ("AGG-1", t(66), t(67)),
        ("AGG-1", t(70), t(72)),
        ("AGG-1", t(73), t(74)),
        ("AGG-1", t(121), t(123)),
    ]
    assert inc["cells"].to_list()[-1] == ["CELL-1-1", "CELL-2-1"]  # F6 and F7 share it


def test_overall_numbers_match_the_hand_check(result: metrics.Result) -> None:
    # Observable times (detected): 1, 0, 6, 4 (censored), 1, 0.
    # t=0: 6 at risk, 2 detected -> S = 2/3; Greenwood 2/(6*4) = 1/12;
    #      lower band 2/3 / exp(1.96 * sqrt(1/12)) = 0.379 <= 0.5 -> CI low = 0.
    # t=1: 4 at risk (1, 6, 4, 1), 2 detected -> S = 1/3 <= 0.5 -> median = 1;
    #      upper band 1/3 * exp(1.96 * sqrt(1/12 + 2/8)) = 1.03 -> capped at 1, not <= 0.5.
    # t=6: 1 at risk, 1 detected -> S = 0: infinite variance, the upper band never reaches 0.5.
    assert result.overall == metrics.Summary(
        faults=7, unobservable=1, detected=5, delay=Median(1, 0, None)
    )
    assert result.overall.detection_rate == pytest.approx(5 / 6)


def test_per_type_numbers_match_the_hand_check(result: metrics.Result) -> None:
    s = metrics.Summary
    assert result.by_type == {
        # F3 alone: detected at 6 -> S = 0 at once: median 6, no CI.
        "backhaul": s(1, 0, 1, Median(6, None, None)),
        # F7 at 0 (2 at risk -> S = 1/2, lower band 0.125), F1 at 1 -> S = 0: no upper bound.
        "cell_outage": s(2, 0, 2, Median(0, 0, None)),
        # F5 only, unobservable: nothing to estimate.
        "config_push": s(1, 1, 0, Median(None, None, None)),
        # F6 at 1 (2 at risk -> S = 1/2), F4 censored at 4: S never reaches 0, upper band stays 1.
        "congestion": s(2, 0, 1, Median(1, 1, None)),
        "link_cut": s(0, 0, 0, Median(None, None, None)),  # a type with no fault: a zero row
        "site_power": s(1, 0, 1, Median(0, None, None)),
    }
    assert result.by_type["config_push"].detection_rate is None
    assert result.by_type["congestion"].detection_rate == 0.5


# --- Single cases ----------------------------------------------------------------------------


def test_alarm_two_intervals_early_or_late_misses() -> None:
    f = fault("F", "cell_outage", ("CELL-1-1",), 10, 13)
    for at in (8, 14):
        out = metrics.outcome(f, alarms((("CELL-1-1", at),)), gaps(()), t(143) + timedelta(1))
        assert not out.detected and out.time == 3  # censored at 14 - 10 - 1


def test_alarm_on_another_cell_does_not_detect_and_is_false() -> None:
    f = fault("F", "cell_outage", ("CELL-1-1",), 10, 13)
    r = metrics.evaluate(alarms((("CELL-1-2", 11),)), [f], days=[DAY], index=INDEX, gaps=gaps(()))
    assert (r.overall.detected, r.false_incidents) == (0, 1)


def test_partly_gapped_fault_is_observable() -> None:
    f = fault("F", "config_push", ("CELL-3-1",), 100, 104)  # 4 rows, 3 of them gaps
    r = metrics.evaluate(alarms(()), [f], days=[DAY], index=INDEX, gaps=gaps())
    assert (r.overall.unobservable, r.overall.detection_rate) == (0, 0.0)


def test_fault_cut_by_the_window_end_is_censored_there() -> None:
    f = fault("F", "backhaul", ("CELL-2-1",), 140, 143)
    f = replace(f, end=f.end + 10 * metrics.INTERVAL)
    r = metrics.evaluate(alarms(()), [f], days=[DAY], index=INDEX, gaps=gaps(()))
    assert r.outcomes[0].time == len(SLOTS) - 140 - 1


def test_fault_from_before_the_window_matches_but_is_not_scored() -> None:
    f = fault("F", "cell_outage", ("CELL-1-1",), 0, 3)
    early = replace(f, onset=f.onset - metrics.INTERVAL)
    r = metrics.evaluate(
        alarms((("CELL-1-1", 1),)), [early], days=[DAY], index=INDEX, gaps=gaps(())
    )
    assert (r.overall.faults, r.incidents, r.false_incidents) == (0, 1, 0)


def test_non_consecutive_days_and_unknown_sites_are_refused() -> None:
    with pytest.raises(ValueError, match="consecutive"):
        metrics.evaluate(alarms(()), [], days=[DAY, DAY + timedelta(2)], index=INDEX, gaps=gaps(()))
    stray = alarms((("CELL-1-1", 11),)).with_columns(site_id=pl.lit("SITE-99"))
    with pytest.raises(ValueError, match="SITE-99"):
        metrics.incidents(stray, INDEX)


# --- Kaplan-Meier ----------------------------------------------------------------------------


def test_km_median_not_reached_when_most_faults_are_missed() -> None:
    # t=2: 3 at risk, 1 detected -> S = 2/3 > 0.5, but its lower band (0.30) reaches 0.5.
    assert metrics.km_median([2, 5, 5], [True, False, False]) == Median(None, 2, None)


def test_km_counts_detections_before_censorings_at_the_same_time() -> None:
    # t=3: both at risk, 1 detected -> S = 1/2 -> median 3 (censoring first: 1 at risk, S = 0).
    assert metrics.km_median([3, 3], [True, False]).value == 3


def test_km_median_of_all_detected_is_the_lower_sample_median() -> None:
    assert metrics.km_median([4, 1, 2, 3], [True] * 4).value == 2  # S = 1/2 at 2: R says 2.5
    assert metrics.km_median([], []) == Median(None, None, None)


# --- Grading: the fault an incident's label and root are judged against (milestone 15) --------

SITE_1 = ("CELL-1-1", "CELL-1-2")


def grade(
    alarm_at: list[tuple[str, int]], *faults: ground_truth.Fault
) -> tuple[str | None, bool, str | None]:
    """The graded fault's ID, whether it is unclear, and the earlier rule's fault ID."""
    at = tuple((c, t(i)) for c, i in alarm_at)
    span = (min(i for _, i in alarm_at), max(i for _, i in alarm_at))
    cells = tuple(sorted({c for c, _ in alarm_at}))
    incident = correlated("I", cells, len(at), span, (), alarm_at=at).incident
    got, before = metrics.grade(incident, faults), metrics.graded_by_cells(incident, faults)
    return got.fault and got.fault.fault_id, got.unclear, before and before.fault_id


def test_each_alarm_votes_for_the_fault_on_its_cell_at_its_time() -> None:
    # One cell, one fault after the other: the cells tie, the alarms do not.
    first = fault("A", "cell_outage", ("CELL-1-1",), 10, 12)
    second = fault("B", "site_power", SITE_1, 20, 30)
    storm = [("CELL-1-1", 11), *(("CELL-1-1", i) for i in range(20, 24))]
    assert grade(storm, first, second) == ("B", False, "A")


def test_a_fault_without_impact_votes_too() -> None:
    # A cut that only slows its cells still raises alarms: it is a cause like any other.
    mild = fault("B", "link_cut", SITE_1, 10, 20, impact=Impact.NONE)
    late = fault("A", "cell_outage", ("CELL-1-1",), 16, 20)
    assert grade([("CELL-1-1", 11), ("CELL-1-2", 11)], mild) == ("B", False, "B")
    assert grade([("CELL-1-1", 11), ("CELL-1-2", 11), ("CELL-1-1", 16)], mild, late)[0] == "B"


def test_an_incident_none_of_whose_alarms_has_a_fault_is_false() -> None:
    # It spans the fault and shares its cell, but that cell alarmed long after the fault.
    f = fault("A", "cell_outage", ("CELL-1-1",), 10, 12)
    assert grade([("CELL-1-2", 11), ("CELL-1-1", 16)], f) == (None, False, "A")


def test_a_tie_goes_to_the_onset_nearest_the_first_alarm() -> None:
    late = fault("A", "cell_outage", ("CELL-1-1",), 14, 20)
    early = fault("B", "config_push", ("CELL-1-2",), 11, 20)
    assert grade([("CELL-1-2", 11), ("CELL-1-1", 14)], late, early) == ("B", False, "A")


def test_a_tie_between_types_is_unclear_and_within_a_type_takes_the_lower_id() -> None:
    a = fault("A", "cell_outage", ("CELL-1-1",), 10, 20)
    b = fault("B", "config_push", ("CELL-1-2",), 10, 20)
    both = [("CELL-1-1", 10), ("CELL-1-2", 10)]
    assert grade(both, a, b) == (None, True, "A")
    assert grade(both, replace(b, fault_type="cell_outage"), a) == ("A", False, "A")
