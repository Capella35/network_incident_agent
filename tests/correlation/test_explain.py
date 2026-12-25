"""`correlation.explain`: a root's twins and its PREDICTED cut-off and rerouted sites, from the
stored ranking on the MESH fixture (milestone 10, step 7)."""

from __future__ import annotations

from common.power import PowerEvent
from correlation import explain
from tests.correlation.conftest import MESH, alarms, each, ranked_on_mesh, t


def _stored(cells: list[str], power: tuple[PowerEvent, ...] = ()) -> list[dict[str, object]]:
    rows = each(cells, (0, 1), traffic_ratio=0.0)
    ranking = ranked_on_mesh(alarms(cells, (0, 1)), rows, power)
    return [c.as_json() for c in ranking.candidates]


def test_a_sites_power_shows_its_twins_and_cuts_off_that_site_alone() -> None:
    gasp = (PowerEvent("PWR-1", "SITE-1", t(0)),)  # its power failed: it said so
    view = explain.root_view(MESH, _stored(["CELL-1-1", "CELL-1-2"], gasp))
    assert view is not None
    assert view.failed == ("SITE-1",)
    # its aggregation node (SITE-2 reroutes), its only uplink, the pair cutting AGG-1 off
    assert view.twins == (("AGG-1",), ("LNK-1",), ("LNK-5", "LNK-6"))
    assert (view.cut_off, view.rerouted) == (("SITE-1",), ())


def test_a_compound_cut_is_both_links_and_reroutes_nothing_it_cuts_off() -> None:
    view = explain.root_view(MESH, _stored(["CELL-1-1", "CELL-1-2", "CELL-2-1", "CELL-3-1"]))
    assert view is not None
    assert view.failed == ("LNK-6", "LNK-7")
    assert view.cut_off == ("SITE-1", "SITE-2", "SITE-3")
    assert view.rerouted == ()


def test_a_dual_homed_sites_main_uplink_reroutes_it() -> None:
    stored = [{"node_id": "LNK-2", "score": 1.0, "signature": "link_cut", "matches": {}}]
    view = explain.root_view(MESH, stored)
    assert view is not None
    assert (view.cut_off, view.rerouted, view.twins) == ((), ("SITE-2",), ())


def test_no_candidate_no_view() -> None:
    assert explain.root_view(MESH, []) is None
