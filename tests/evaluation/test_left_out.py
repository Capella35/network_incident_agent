from datetime import UTC, datetime, timedelta

import pytest

from evaluation import left_out
from evaluation.left_out import FalseIncident

T0 = datetime(2013, 11, 5, 2, 0, tzinfo=UTC)


def false(minutes: int, *cells: str) -> FalseIncident:
    at = T0 + timedelta(minutes=minutes)
    return FalseIncident(frozenset(cells), at, at.date(), frozenset({"traffic_voice"}), 1, 1.0)


def test_an_event_needs_a_shared_cell_within_an_hour() -> None:
    found = [false(0, "A"), false(60, "A"), false(130, "A"), false(0, "B")]
    assert [len(e) for e in left_out.events(found)] == [1, 2, 1]


def test_an_incident_can_link_two_events_into_one() -> None:
    assert len(left_out.events([false(0, "A"), false(10, "B"), false(20, "A", "B")])) == 1


def test_the_interval_covers_days_and_not_only_incidents() -> None:
    assert left_out.day_interval([1] * 14) == (1.0, 1.0)
    low, high = left_out.day_interval([14] + [0] * 13)  # the same mean, all on one day
    assert low == 0.0 and high > 2.0


def _spread(n: int) -> list[FalseIncident]:
    return [false(1440 * (i % 10) + 120 * (i // 10), f"C{i}") for i in range(n)]


def test_enough_spread_events_pass_and_too_few_stop() -> None:
    assert left_out.failures(_spread(20), 1.0) == []
    assert left_out.failures(_spread(19), 1.0) == ["19 distinct events < 20"]
    assert left_out.failures(_spread(20), 2.5) == ["control ratio 2.50 > 2.0"]


def test_one_cell_or_a_few_days_cannot_carry_the_count() -> None:
    one_cell = [false(1440 * i, "A") for i in range(20)]
    assert left_out.failures(one_cell, 1.0) == ["A in 100% of the events > 25%"]
    two_days = [false(1440 * (i % 2), f"C{i}") for i in range(20)]
    assert left_out.failures(two_days, 1.0) == ["2 days < 7"]


def test_no_false_incident_is_a_stop_not_a_crash() -> None:
    assert left_out.failures([], 1.0) == ["0 distinct events < 20", "0 days < 7"]


@pytest.mark.parametrize("minutes", [59, 60])
def test_the_hour_is_inclusive(minutes: int) -> None:
    assert len(left_out.events([false(0, "A"), false(minutes, "A")])) == 1


def test_a_champion_no_fitting_row_alarms_on_is_flagged() -> None:
    days = [T0.date()]
    found = [false(0, "A")]
    for share, flagged in ((0.0, True), (0.01, False)):
        m = left_out.Measured(days, days, share, [found], [found], found, "detector/2")
        assert (left_out.SHARE_0 in left_out.render(m)) is flagged
