"""`correlation.group` on hand-written alarms over the small SYNTHETIC topology in
`tests.factories` (AGG-1: CELL-1-1, CELL-1-2, CELL-2-1; AGG-2: CELL-3-1)."""

from __future__ import annotations

from datetime import datetime

import pytest

from common.alarms import AlarmMessage
from common.domain import load_domain
from common.telemetry import INTERVAL
from correlation.config import Settings, correlator_version
from correlation.group import Incident, group, incident_id
from tests.factories import ALARM_AT, INDEX, alarm_message

SETTINGS = Settings.model_validate(
    {"window": 1, "settle": 6, "weights": {"signature": 1, "coverage": 1, "purity": 1}}
)


def t(i: int) -> datetime:
    return ALARM_AT + i * INTERVAL


def alarm(cell: str, i: int, *, run: str = "run-1", detector: str = "detector/1") -> AlarmMessage:
    return alarm_message(run=run, at=t(i), cell_id=cell, detector_version=detector)


def correlate(batch: list[AlarmMessage], until: int = 100) -> list[Incident]:
    return group(batch, INDEX, settings=SETTINGS, until=t(until))


def test_a_storm_under_one_aggregation_node_is_one_incident() -> None:
    storm = [alarm("CELL-1-1", 0), alarm("CELL-1-2", 0), alarm("CELL-2-1", 1), alarm("CELL-1-1", 2)]
    (inc,) = correlate(storm)
    assert inc.affected_cells == ("CELL-1-1", "CELL-1-2", "CELL-2-1")
    assert inc.alarm_ids == tuple(a.alarm_id for a in sorted(storm, key=_order))
    assert (inc.aggregation_node, inc.opened_at, inc.updated_at) == ("AGG-1", t(0), t(2))
    assert (inc.detector_model_version, inc.correlator_version) == (
        "detector/1",
        correlator_version(SETTINGS),
    )


def test_simultaneous_alarms_under_two_aggregation_nodes_are_two_incidents() -> None:
    result = correlate([alarm("CELL-3-1", 5), alarm("CELL-1-1", 5)])
    first = sorted([alarm("CELL-3-1", 5), alarm("CELL-1-1", 5)], key=_order)[0]
    assert result[0].alarm_ids[0] == first.alarm_id  # order: (opened_at, first alarm ID)
    assert sorted((i.aggregation_node, i.affected_cells) for i in result) == [
        ("AGG-1", ("CELL-1-1",)),
        ("AGG-2", ("CELL-3-1",)),
    ]


def test_the_same_cell_after_a_gap_longer_than_settle_is_two_incidents() -> None:
    result = correlate([alarm("CELL-1-1", 0), alarm("CELL-1-1", 7)], until=7)
    # The first settled (7 > settle 6 intervals quiet) before the second alarm's interval.
    assert [(i.opened_at, i.settled) for i in result] == [(t(0), True), (t(7), False)]


@pytest.mark.parametrize(("gap", "incidents"), [(1, 1), (2, 2), (6, 2)])
def test_a_gap_up_to_window_joins_and_a_longer_one_opens_a_new_incident(
    gap: int, incidents: int
) -> None:
    assert len(correlate([alarm("CELL-1-1", 0), alarm("CELL-1-2", gap)])) == incidents


def test_out_of_order_and_repeated_alarms_give_the_same_result() -> None:
    batch = [
        alarm(cell, i)
        for cell, i in [("CELL-1-1", 0), ("CELL-1-2", 1), ("CELL-3-1", 1), ("CELL-1-1", 9)]
    ]
    # Reversed, then redelivered (Kafka is at-least-once): each alarm counts once.
    shuffled = [*reversed(batch), batch[1], batch[3]]
    assert correlate(shuffled) == correlate(batch)
    assert len(correlate(batch)) == 3


def test_an_incident_settles_more_than_settle_intervals_after_its_last_alarm() -> None:
    batch = [alarm("CELL-1-1", 0)]
    assert [i.settled for i in correlate(batch, until=6)] == [False]
    assert [i.settled for i in correlate(batch, until=7)] == [True]


def test_runs_and_detector_versions_never_share_an_incident() -> None:
    result = correlate(
        [
            alarm("CELL-1-1", 0),
            alarm("CELL-1-2", 0, run="run-2"),
            alarm("CELL-2-1", 0, detector="detector/2"),
        ]
    )
    assert sorted((i.replay_run_id, i.detector_model_version) for i in result) == [
        ("run-1", "detector/1"),
        ("run-1", "detector/2"),
        ("run-2", "detector/1"),
    ]


def test_incident_ids_are_deterministic_and_change_with_the_settings() -> None:
    first = alarm("CELL-1-1", 0)
    (inc,) = correlate([first])
    assert inc.incident_id == incident_id("run-1", first.alarm_id, correlator_version(SETTINGS))
    assert load_domain().entity("Incident").matches(inc.incident_id)
    retuned = SETTINGS.model_copy(update={"settle": 7})
    (other,) = group([first], INDEX, settings=retuned, until=t(100))
    assert other.incident_id != inc.incident_id


@pytest.mark.parametrize(
    "site", ["SITE-9", "SITE-3"], ids=["site-not-in-topology", "cell-not-of-site"]
)
def test_an_alarm_whose_cell_and_site_do_not_match_the_topology_is_refused(site: str) -> None:
    with pytest.raises(ValueError, match="is not a cell of"):
        correlate([alarm("CELL-1-1", 0).model_copy(update={"site_id": site})])


def test_an_early_or_naive_until_is_refused() -> None:
    with pytest.raises(ValueError, match="before the last alarm"):
        correlate([alarm("CELL-1-1", 5)], until=4)
    with pytest.raises(ValueError, match="no time zone"):
        group([], INDEX, settings=SETTINGS, until=t(0).replace(tzinfo=None))


def _order(a: AlarmMessage) -> tuple[datetime, str]:
    return a.interval_start, a.alarm_id
