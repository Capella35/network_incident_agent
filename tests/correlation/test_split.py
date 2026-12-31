"""`correlation.split` on the small SYNTHETIC topology (`tests/correlation/conftest.py`): which
incidents come apart, which stay whole, and that no alarm is lost."""

from __future__ import annotations

from dataclasses import replace

import pytest

from common.alarms import AlarmMessage
from common.domain import load_domain
from correlation.group import Incident, group
from correlation.rank import Inputs, Ranking, rank
from correlation.split import split
from producer import topology
from tests.correlation.conftest import (
    SETTINGS,
    Override,
    alarms,
    each,
    evidence,
    inputs,
    mesh_inputs,
    t,
)
from tests.factories import INDEX, alarm_message

SITE_1 = ("CELL-1-1", "CELL-1-2")
AT = range(4)


def _split(
    storm: list[AlarmMessage], given: Inputs
) -> tuple[Incident, list[tuple[Incident, Ranking]]]:
    """The one incident `storm` forms, and what it is split into."""
    (whole,) = group(storm, given.index, settings=given.settings, until=t(100))
    by_id = {a.alarm_id: a for a in storm}
    return whole, split(whole, [by_id[a] for a in whole.alarm_ids], given)


def _down(*cells: str) -> Override:
    return each(cells, AT, traffic_ratio=0.0)


def _roots(parts: list[tuple[Incident, Ranking]]) -> dict[str, tuple[str, ...]]:
    return {r.root.node_id: i.affected_cells for i, r in parts}


TWO_CELLS = alarms(["CELL-1-1"], AT) + alarms(["CELL-2-1"], range(1, 4))


def test_two_local_faults_become_two_incidents_with_their_own_roots() -> None:
    whole, parts = _split(TWO_CELLS, inputs(_down("CELL-1-1", "CELL-2-1")))
    assert _roots(parts) == {"CELL-1-1": ("CELL-1-1",), "CELL-2-1": ("CELL-2-1",)}
    assert sorted(a for i, _ in parts for a in i.alarm_ids) == sorted(whole.alarm_ids)
    assert len({i.incident_id for i, _ in parts}) == 2
    by_cell = {i.affected_cells[0]: i for i, _ in parts}
    assert by_cell["CELL-1-1"].incident_id == whole.incident_id  # it holds the first alarm
    assert by_cell["CELL-2-1"].opened_at == t(1)
    assert {i.settled for i, _ in parts} == {whole.settled}


def test_each_part_is_ranked_as_an_incident_of_its_own() -> None:
    given = inputs(_down("CELL-1-1", "CELL-2-1"))
    _, parts = _split(TWO_CELLS, given)
    by_id = {a.alarm_id: a for a in TWO_CELLS}
    for incident, ranking in parts:
        assert ranking == rank(incident, [by_id[a] for a in incident.alarm_ids], given)


def test_the_order_of_the_alarms_does_not_matter() -> None:
    given = inputs(_down("CELL-1-1", "CELL-2-1"))
    assert _split(TWO_CELLS, given) == _split(TWO_CELLS[::-1], given)


def test_faults_that_alarm_in_the_same_interval_stay_together() -> None:
    """A known limit: one failure's sites open together too, and must not come apart."""
    storm = alarms(["CELL-1-1", "CELL-2-1"], AT)
    whole, parts = _split(storm, inputs(_down("CELL-1-1", "CELL-2-1")))
    assert [i for i, _ in parts] == [whole]


def test_the_setting_turns_it_off() -> None:
    off = SETTINGS.model_copy(update={"split": False})
    given = Inputs(INDEX, evidence(_down("CELL-1-1", "CELL-2-1")), (), off, ())
    whole, parts = _split(TWO_CELLS, given)
    assert [i for i, _ in parts] == [whole]


@pytest.mark.parametrize(
    ("cells", "down"),
    [
        ((*SITE_1, "CELL-2-1"), (*SITE_1, "CELL-2-1")),  # one backhaul failure
        (("CELL-1-1", "CELL-2-1"), ("CELL-1-1",)),  # a cell outage and a stray alarm
        (("CELL-1-1", "CELL-2-1"), ()),  # nothing any signature matches
        (SITE_1, ("CELL-1-1",)),  # one site: never split
    ],
)
def test_an_incident_with_one_cause_or_none_found_stays_whole(
    cells: tuple[str, ...], down: tuple[str, ...]
) -> None:
    whole, parts = _split(alarms(cells, AT), inputs(_down(*down)))
    assert [i for i, _ in parts] == [whole]


def test_a_cut_keeps_the_sites_it_only_rerouted() -> None:
    """SITE-2 has a backup uplink: it alarms on its reroute's latency, its traffic normal."""
    whole, parts = _split(alarms([*SITE_1, "CELL-2-1"], AT), mesh_inputs(_down(*SITE_1)))
    assert [i for i, _ in parts] == [whole]


def test_a_local_fault_beside_a_cut_leaves_it() -> None:
    """SITE-1 cut off at 0; on dual-homed SITE-2, its cell down from 3: no one failure."""
    storm = alarms(SITE_1, range(4)) + alarms(["CELL-2-1"], range(3, 6))
    down = each(SITE_1, range(6), traffic_ratio=0.0) | each(
        ["CELL-2-1"], range(3, 6), traffic_ratio=0.0
    )
    _, parts = _split(storm, mesh_inputs(down))
    assert [i.affected_cells for i, _ in parts] == [SITE_1, ("CELL-2-1",)]


HOT = {"load_ratio": 0.95, "load_vs_baseline": 1.5, "traffic_ratio": 1.3}


def _hot_neighbor(down: tuple[str, ...], *, keep: bool) -> list[tuple[Incident, Ranking]]:
    """`down` dark from 0, SITE-2's cell overloaded from 3, on the mesh."""
    storm = alarms(down, range(4)) + alarms(["CELL-2-1"], range(3, 6))
    seen = each(down, range(6), traffic_ratio=0.0) | each(["CELL-2-1"], range(3, 6), **HOT)
    settings = SETTINGS.model_copy(update={"keep_overload": keep})
    return _split(storm, replace(mesh_inputs(seen), settings=settings))[1]


def test_an_overloaded_neighbor_stays_with_the_failure_that_rerouted_traffic() -> None:
    (kept,) = _hot_neighbor(SITE_1, keep=True)
    assert kept[0].affected_cells == (*SITE_1, "CELL-2-1")
    apart = _hot_neighbor(SITE_1, keep=False)  # Milestone 13's split
    assert [i.affected_cells for i, _ in apart] == [SITE_1, ("CELL-2-1",)]


def test_an_overload_beside_a_local_fault_still_leaves() -> None:
    """One dead cell reroutes nothing."""
    parts = _hot_neighbor(("CELL-1-1",), keep=True)
    assert sorted(i.affected_cells for i, _ in parts) == [("CELL-1-1",), ("CELL-2-1",)]


def alarm_on(index: topology.Index, cell: str, i: int) -> AlarmMessage:
    return alarm_message(run="run-1", at=t(i), cell_id=cell, site_id=index.parent(cell))


def _wide(sites: int) -> topology.Index:
    """AGG-1 over `sites` sites of two cells each (SYNTHETIC)."""
    core, agg, site, cell = (n.name for n in load_domain().topology_types())

    def node(node_id: str, kind: str, parent: str | None) -> topology.Node:
        return topology.Node(node_id, kind, parent, 45.46, 9.19)

    nodes = [node("CORE-1", core, None), node("AGG-1", agg, "CORE-1")]
    for s in range(1, sites + 1):
        nodes.append(node(f"SITE-{s}", site, "AGG-1"))
        nodes += [node(f"CELL-{s}-{k}", cell, f"SITE-{s}") for k in (1, 2)]
    return topology.Index(nodes)


def test_three_faults_become_three_incidents_and_a_stray_alarm_stays_with_one() -> None:
    index = _wide(5)
    down = ("CELL-1-1", "CELL-2-1", "CELL-3-1")
    dark = each(down, range(-2, 8), traffic_ratio=0.0)
    given = Inputs(index, evidence(dark, index=index), (), SETTINGS, ())
    storm = [alarm_on(index, c, i) for i, c in enumerate((*down, "CELL-4-1"))]
    whole, parts = _split(storm, given)
    assert {r.root.node_id for _, r in parts[1:]} < set(down)
    assert sorted(len(i.affected_cells) for i, _ in parts) == [1, 1, 2]
    assert sorted(a for i, _ in parts for a in i.alarm_ids) == sorted(whole.alarm_ids)
