"""`correlation.group` on hand-written alarms (`tests/correlation/conftest.py`)."""

from __future__ import annotations

from datetime import datetime

import pytest

from common.alarms import AlarmMessage
from common.domain import load_domain
from correlation.config import correlator_version
from correlation.group import group, incident_id
from producer import topology
from tests.correlation.conftest import SETTINGS, alarm, correlate, t
from tests.factories import INDEX, alarm_message


def test_a_storm_under_one_aggregation_node_is_one_incident() -> None:
    storm = [alarm("CELL-1-1", 0), alarm("CELL-1-2", 0), alarm("CELL-2-1", 1), alarm("CELL-1-1", 2)]
    (inc,) = correlate(storm)
    assert inc.affected_cells == ("CELL-1-1", "CELL-1-2", "CELL-2-1")
    assert inc.alarm_ids == tuple(a.alarm_id for a in sorted(storm, key=_order))
    assert (inc.aggregation_nodes, inc.opened_at, inc.updated_at) == (("AGG-1",), t(0), t(2))
    assert (inc.detector_model_version, inc.correlator_version) == (
        "detector/1",
        correlator_version(SETTINGS),
    )


def test_simultaneous_alarms_under_two_aggregation_nodes_are_two_incidents() -> None:
    result = correlate([alarm("CELL-3-1", 5), alarm("CELL-1-1", 5)])
    first = sorted([alarm("CELL-3-1", 5), alarm("CELL-1-1", 5)], key=_order)[0]
    assert result[0].alarm_ids[0] == first.alarm_id  # order: (opened_at, first alarm ID)
    assert sorted((i.aggregation_nodes, i.affected_cells) for i in result) == [
        (("AGG-1",), ("CELL-1-1",)),
        (("AGG-2",), ("CELL-3-1",)),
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


# Milestone 10: a mesh beside the tree. AGG-1 > SITE-1 (single-homed), SITE-2 (backup to AGG-2);
# AGG-2 > SITE-3; AGG-3 > SITE-4; a ring link joins AGG-2 and AGG-3 only.
def _mesh() -> topology.Index:
    def node(node_id: str, level: int, parent: str | None) -> topology.Node:
        return topology.Node(node_id, load_domain().topology_types()[level].name, parent, 45.4, 9.2)

    homes = ((1, 1), (2, 1), (3, 2), (4, 3))  # (site, aggregation node)
    nodes = [node("CORE-1", 0, None), *(node(f"AGG-{a}", 1, "CORE-1") for a in (1, 2, 3))]
    for s, a in homes:
        nodes += [node(f"SITE-{s}", 2, f"AGG-{a}"), node(f"CELL-{s}-1", 3, f"SITE-{s}")]
    links = [topology.Link(f"LNK-{s}", "main", f"SITE-{s}", f"AGG-{a}") for s, a in homes]
    links += [
        topology.Link("LNK-5", "backup", "SITE-2", "AGG-2"),
        topology.Link("LNK-6", "ring", "AGG-2", "AGG-3"),
        topology.Link("LNK-7", "core_uplink", "AGG-1", "CORE-1"),
        topology.Link("LNK-8", "core_uplink", "AGG-3", "CORE-1"),
    ]
    return topology.Index(nodes, links)


MESH = _mesh()


def _alarm(cell: str, i: int, run: str = "run-1") -> AlarmMessage:
    return alarm_message(run=run, at=t(i), cell_id=cell, site_id=MESH.parent(cell))


def _segments(*cells_at: tuple[str, int]) -> list[tuple[tuple[str, ...], tuple[str, ...]]]:
    found = group([_alarm(c, i) for c, i in cells_at], MESH, settings=SETTINGS, until=t(40))
    return sorted((i.aggregation_nodes, i.affected_cells) for i in found)


def test_a_reroute_makes_sites_under_two_aggregation_nodes_one_incident() -> None:
    # AGG-1 fails: SITE-2 reroutes over its backup to AGG-2, whose SITE-3 congests
    assert _segments(("CELL-2-1", 0), ("CELL-3-1", 1)) == [
        (("AGG-1", "AGG-2"), ("CELL-2-1", "CELL-3-1"))
    ]


def test_sites_with_no_shared_uplink_node_stay_apart() -> None:
    assert _segments(("CELL-1-1", 0), ("CELL-3-1", 0), ("CELL-1-1", 30)) == [
        (("AGG-1",), ("CELL-1-1",)),
        (("AGG-1",), ("CELL-1-1",)),  # 30 intervals later: past the window
        (("AGG-2",), ("CELL-3-1",)),
    ]
    assert len(_segments(("CELL-1-1", 0), ("CELL-4-1", 0))) == 2
    # ring neighbours alone do not join: concurrent faults there are unrelated
    assert len(_segments(("CELL-3-1", 0), ("CELL-4-1", 0))) == 2


def test_an_alarm_that_bridges_two_incidents_makes_them_one() -> None:
    # window 1: SITE-1's (AGG-1) and SITE-3's (AGG-2) incidents open apart, a SITE-1 alarm
    # extends the first; then SITE-2 (main AGG-1, backup AGG-2) bridges the two
    batch = [
        _alarm("CELL-1-1", 0),
        _alarm("CELL-3-1", 0),
        _alarm("CELL-1-1", 1),
        _alarm("CELL-2-1", 1),
    ]
    ordered = sorted(batch, key=_order)
    found = group(batch, MESH, settings=SETTINGS, until=t(40))
    assert [i.aggregation_nodes for i in found] == [("AGG-1", "AGG-2")]
    assert found[0].alarm_ids == tuple(a.alarm_id for a in ordered)
    version = correlator_version(SETTINGS)
    assert found[0].incident_id == incident_id("run-1", ordered[0].alarm_id, version)
    # the same set in any order, or repeated, gives the same incident (Kafka: at-least-once)
    assert group([*reversed(batch), batch[2]], MESH, settings=SETTINGS, until=t(40)) == found


def test_segments_never_join_across_runs() -> None:
    batch = [_alarm("CELL-2-1", 0), _alarm("CELL-3-1", 0, run="run-2")]
    assert len(group(batch, MESH, settings=SETTINGS, until=t(40))) == 2
