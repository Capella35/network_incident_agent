"""`correlation.rank`: one hand-written incident per fault type, its planted root ranked #1
(milestone 3, step 3), on the small SYNTHETIC topology of `tests/correlation/conftest.py`.
Evidence: `conftest.evidence`."""

from __future__ import annotations

from dataclasses import replace

import pytest

from common.changes import ChangeEvent
from common.domain.signatures import Predicate, load_signatures
from common.power import PowerEvent, PowerKind
from correlation import rank as rank_module
from correlation.group import group
from correlation.rank import PREDICATES, Candidate, Inputs, rank, violations
from tests.correlation.conftest import (
    CELL,
    HOT,
    MESH,
    SETTINGS,
    SITE,
    alarm,
    alarms,
    correlate,
    each,
    evidence,
    mesh_inputs,
    ranked,
    ranked_on_mesh,
    t,
)
from tests.factories import INDEX


def test_cell_outage_ranks_the_cell_first() -> None:
    r = ranked(
        alarms(["CELL-1-1"], range(3)),
        each(["CELL-1-1"], range(3), traffic_ratio=0.01),
    )
    assert (r.root.node_id, r.root.signature) == ("CELL-1-1", "cell_outage")
    assert [c.node_id for c in r.candidates] == ["CELL-1-1", "SITE-1", "AGG-1", "CORE-1"]
    assert r.root.as_json() == {
        "node_id": "CELL-1-1",
        "score": 3.0,
        "signature": "cell_outage",
        "matches": {"cell_outage": 1.0, "congestion": 0.0},
    }
    assert r.violations == ()


def test_site_power_ranks_the_site_first() -> None:
    cells = ["CELL-1-1", "CELL-1-2"]
    r = ranked(alarms(cells, range(2)), each(cells, range(2), traffic_ratio=0.0))
    assert (r.root.node_id, r.root.signature) == ("SITE-1", "site_power")
    assert r.violations == ()


def test_backhaul_ranks_the_aggregation_node_first() -> None:
    cells = ["CELL-1-1", "CELL-1-2", "CELL-2-1"]  # every site under AGG-1 loses its traffic
    r = ranked(alarms(cells, (0, 1)), each(cells, (0, 1), traffic_ratio=0.0))
    assert (r.root.node_id, r.root.signature) == ("AGG-1", "backhaul")
    assert r.violations == ()


def test_congestion_on_one_cell_ranks_the_cell_first() -> None:
    hot = each(["CELL-1-1"], range(3), **HOT)
    r = ranked(alarms(["CELL-1-1"], range(3)), hot)
    assert (r.root.node_id, r.root.signature) == ("CELL-1-1", "congestion")
    assert r.violations == ()


def test_config_push_ranks_the_changed_site_first() -> None:
    cells = ["CELL-1-1", "CELL-1-2"]
    storm = alarms(cells, range(5))
    falling = {(c, i): {"traffic_ratio": 0.9 - 0.1 * i} for c in cells for i in range(5)}
    r = ranked(storm, falling, (ChangeEvent("CHG-1", "SITE-1", t(-1)),))
    assert (r.root.node_id, r.root.signature) == ("SITE-1", "config_push")
    assert r.violations == ()
    # A change at the first alarm counts too, and satisfies the constraint.
    at_onset = ranked(storm, falling, (ChangeEvent("CHG-1", "SITE-1", t(0)),))
    assert (at_onset.root.signature, at_onset.violations) == ("config_push", ())
    # The same degradation with the change after onset matches no signature at the site.
    late = ranked(storm, falling, (ChangeEvent("CHG-1", "SITE-1", t(1)),))
    assert late.root.signature != "config_push"


def test_config_push_that_alarms_partway_down_its_decline() -> None:
    """The decline starts right after the change (t(-2)); the detector first alarms at t(2), 4
    intervals later, with only 2 falling intervals left inside the incident."""
    cells = ["CELL-1-1", "CELL-1-2"]
    falling = {(c, i): {"traffic_ratio": 0.9 - 0.1 * (i + 2)} for c in cells for i in range(-2, 5)}
    r = ranked(alarms(cells, range(2, 5)), falling, (ChangeEvent("CHG-1", "SITE-1", t(-2)),))
    assert (r.root.node_id, r.root.signature) == ("SITE-1", "config_push")


def test_config_push_found_hours_after_its_change() -> None:
    """A slow decline the detector first alarms on hours after the change (the training weeks
    saw up to 36 intervals): the change is found up to the limit, not beyond it."""
    cells = ["CELL-1-1", "CELL-1-2"]
    lag = int(load_signatures()["config_push"].thresholds["alarm_lag_max_intervals"])
    storm = alarms(cells, range(3))
    (incident,) = correlate(storm)
    for at, found in ((-(lag - 1), True), (-lag, True), (-lag - 1, False)):
        # the same decline each time, starting right after its change
        falling = {
            (c, i): {"traffic_ratio": 0.9 - 0.01 * (i - at)} for c in cells for i in range(at, 3)
        }
        changes = (ChangeEvent("CHG-1", "SITE-1", t(at)),)
        rows = evidence(falling, range(at - 2, 5))
        r = rank(incident, storm, Inputs(INDEX, rows, changes, SETTINGS, ()))
        assert (r.root.signature == "config_push") is found, at


def test_an_incident_matching_no_signature_records_the_violation() -> None:
    r = ranked([alarm("CELL-1-1", 0)], {})  # an alarm on normal telemetry: a false alarm
    assert (r.root.node_id, r.root.signature) == ("CELL-1-1", None)
    assert r.violations == ("root CELL-1-1 (Cell) matches no fault type's signature",)


def test_constraints_on_a_given_root() -> None:
    cells = ["CELL-1-1", "CELL-1-2"]
    alarms = [alarm(c, 0) for c in cells]
    (incident,) = correlate(alarms)
    inputs = Inputs(INDEX, evidence({}), (), SETTINGS, ())
    no_change = Candidate("SITE-1", SITE, 3.0, "config_push", matches=(), coverage=1.0, purity=1.0)
    assert violations(no_change, incident, inputs) == (
        "config_push without a change event on an affected site by onset",
    )
    wrong_level = Candidate(
        "SITE-1", SITE, 3.0, "cell_outage", matches=(), coverage=1.0, purity=1.0
    )
    assert violations(wrong_level, incident, inputs) == (
        "root SITE-1 is a Site, not a root level of cell_outage",
    )
    elsewhere = Candidate(
        "CELL-3-1", CELL, 1.0, "cell_outage", matches=(), coverage=1.0, purity=1.0
    )
    assert violations(elsewhere, incident, inputs) == (
        "affected cells not cut off by root CELL-3-1: ['CELL-1-1', 'CELL-1-2']",
    )
    after = Inputs(INDEX, evidence({}), (ChangeEvent("CHG-1", "SITE-1", t(-1)),), SETTINGS, ())
    assert violations(no_change, incident, after) == ()


def test_every_predicate_is_implemented() -> None:
    assert set(PREDICATES) == set(Predicate)


def test_alarms_must_be_the_incidents() -> None:
    alarms = [alarm("CELL-1-1", 0)]
    (incident,) = correlate(alarms)
    with pytest.raises(ValueError, match="not the incident's alarms"):
        rank(incident, [alarm("CELL-1-2", 0)], Inputs(INDEX, evidence({}), (), SETTINGS, ()))


# --- Milestone 10: transport candidates on MESH ------------------------------------------


def test_twins_tie_and_the_simplest_explanation_ranks_first() -> None:
    # SITE-1 down: its power, its only uplink LNK-1, AGG-1 (SITE-2 reroutes over its backup)
    # and the pair LNK-5 + LNK-6 (AGG-1 cut off) all cut off exactly SITE-1's cells
    cells = ["CELL-1-1", "CELL-1-2"]
    gasp = PowerEvent("PWR-1", "SITE-1", t(0))
    r = ranked_on_mesh(alarms(cells, (0, 1)), each(cells, (0, 1), traffic_ratio=0.0), (gasp,))
    top = [(c.failed, c.signature) for c in r.candidates[:4]]
    assert top == [
        (("SITE-1",), "site_power"),  # its gasp arrived: a node before a link, the deeper first
        (("AGG-1",), "backhaul"),
        (("LNK-1",), "link_cut"),
        (("LNK-5", "LNK-6"), "link_cut"),  # one element before a pair
    ]
    assert len({c.score for c in r.candidates[:4]}) == 1  # the telemetry cannot tell them apart
    assert "LNK-3" not in {c.node_id for c in r.candidates}  # cuts off none of its cells
    just_before = (PowerEvent("PWR-1", "SITE-1", t(-1)),)  # sent the interval before: counts
    rows = each(cells, (0, 1), traffic_ratio=0.0)
    assert ranked_on_mesh(alarms(cells, (0, 1)), rows, just_before).root.node_id == "SITE-1"


def test_a_silent_site_ranks_after_the_links_it_ties_with() -> None:
    cells = ["CELL-1-1", "CELL-1-2"]
    rows = each(cells, (0, 1), traffic_ratio=0.0)
    late = PowerEvent("PWR-1", "SITE-1", t(1))  # after it lost service: not its gasp
    early = PowerEvent("PWR-3", "SITE-1", t(-2))  # two intervals before: reports something else
    other = PowerEvent("PWR-2", "SITE-2", t(0))  # another site's gasp says nothing of SITE-1
    for power in [(), (late, early, other)]:
        r = ranked_on_mesh(alarms(cells, (0, 1)), rows, power)
        assert [c.failed for c in r.candidates[:4]] == [
            ("LNK-1",),  # its uplink was cut: the links before every node
            ("LNK-5", "LNK-6"),
            ("SITE-1",),
            ("AGG-1",),
        ]


@pytest.mark.parametrize(
    ("at", "lookback", "root"),
    [
        (0, 24, "SITE-1"),
        (-24, 24, "SITE-1"),  # the mains was lost hours before the site went down
        (-25, 24, "LNK-1"),  # too long ago: another event
        (1, 24, "LNK-1"),  # after it went down
        (-24, 0, "LNK-1"),  # not read at all: the baseline of `make many-schedules`
    ],
)
def test_a_battery_alarm_before_the_outage_says_the_power_failed(
    at: int, lookback: int, root: str
) -> None:
    cells = ["CELL-1-1", "CELL-1-2"]
    power = (PowerEvent("PWR-1", "SITE-1", t(at), PowerKind.ON_BATTERY),)
    settings = SETTINGS.model_copy(update={"battery_lookback": lookback})
    inputs = replace(mesh_inputs(each(cells, (0, 1), traffic_ratio=0.0), power), settings=settings)
    found = alarms(cells, (0, 1))
    (incident,) = group(found, MESH, settings=settings, until=t(100))
    assert rank(incident, found, inputs).root.node_id == root


def test_with_no_power_loss_fault_no_site_is_silent(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(rank_module, "power_loss_floor", lambda: None)
    cells = ["CELL-1-1", "CELL-1-2"]
    r = ranked_on_mesh(alarms(cells, (0, 1)), each(cells, (0, 1), traffic_ratio=0.0))
    order = [c.node_id for c in r.candidates]
    assert order.index("SITE-1") < order.index("LNK-1")  # no gasp to expect: the old order


def test_a_gasp_for_an_earlier_outage_of_the_site_does_not_count() -> None:
    # SITE-1 lost power at -2 (and said so), came back at -1, and is cut off from 0
    cells = ["CELL-1-1", "CELL-1-2"]
    rows = {**each(cells, (-2,), traffic_ratio=0.0), **each(cells, (0, 1), traffic_ratio=0.0)}
    earlier = (PowerEvent("PWR-1", "SITE-1", t(-2)),)
    order = [c.node_id for c in ranked_on_mesh(alarms(cells, (0, 1)), rows, earlier).candidates]
    assert order.index("LNK-1") < order.index("SITE-1")


def test_a_loss_of_service_before_the_incident_counts() -> None:
    # a follow-on incident: the cells were down just before it opened, back now
    cells = ["CELL-1-1", "CELL-1-2"]
    rows = {
        **each(cells, (-3, -2, -1), traffic_ratio=0.0),
        **each(cells, (0, 1), traffic_ratio=1.3),
    }
    r = ranked_on_mesh(alarms(cells, (0, 1)), rows)
    order = [c.node_id for c in r.candidates]
    assert order.index("LNK-1") < order.index("SITE-1")


def test_a_loss_of_service_outside_the_evidence_window_does_not_count() -> None:
    cells = ["CELL-1-1", "CELL-1-2"]  # degraded now; down a day earlier (offline evidence)
    rows = {**each(cells, (-200,), traffic_ratio=0.0), **each(cells, (0, 1), traffic_ratio=0.6)}
    storm = alarms(cells, (0, 1))
    (incident,) = group(storm, MESH, settings=SETTINGS, until=t(100))
    whole_days = Inputs(MESH, evidence(rows, range(-200, 8)), (), SETTINGS, ())
    order = [c.node_id for c in rank(incident, storm, whole_days).candidates]
    assert order.index("SITE-1") < order.index("LNK-1")


def test_silence_says_nothing_about_a_site_that_only_degraded() -> None:
    cells = ["CELL-1-1", "CELL-1-2"]  # degraded, not down: no lost service, no gasp expected
    r = ranked_on_mesh(alarms(cells, (0, 1)), each(cells, (0, 1), traffic_ratio=0.6))
    site = next(c for c in r.candidates if c.node_id == "SITE-1")
    assert site.signature is None
    assert [c.node_id for c in r.candidates].index("SITE-1") < [
        c.node_id for c in r.candidates
    ].index("LNK-1")  # no gasp expected, so the old order: a node before a link


def test_footprints_tied_on_score_keep_the_deeper_first_order() -> None:
    # SITE-2 comes before its parent AGG-1 in `_targets`' order; AGG-1's footprint sorts first
    # by cell ID. A tie on score must not fall to that.
    def cand(node: str, level: str) -> Candidate:
        return Candidate(node, level, 0.8, None, matches=(), coverage=1.0, purity=1.0)

    site, agg = cand("SITE-2", SITE), cand("AGG-1", "AggregationNode")
    order = rank_module.ranked([(("CELL-2-1",), site), (("CELL-1-1", "CELL-2-1"), agg)])
    assert [c.node_id for c in order] == ["SITE-2", "AGG-1"]


def test_a_compound_cut_with_no_single_explanation_ranks_the_pair_first() -> None:
    cells = ["CELL-1-1", "CELL-1-2", "CELL-2-1", "CELL-3-1"]  # both core uplinks cut
    r = ranked_on_mesh(alarms(cells, (0, 1)), each(cells, (0, 1), traffic_ratio=0.0))
    assert (r.root.failed, r.root.level, r.root.signature) == (
        ("LNK-6", "LNK-7"),
        "Link",
        "link_cut",
    )
    assert r.root.as_json()["also"] == "LNK-7"
    assert r.violations == ()
    assert "also" not in r.candidates[1].as_json()  # a single node or link: no second link


def test_rerouted_sites_need_not_alarm_but_cut_off_ones_must_be_down() -> None:
    # AGG-1 fails: SITE-1 down, SITE-2 rerouted (normal traffic, no alarm)
    down = each(["CELL-1-1", "CELL-1-2"], (0, 1), traffic_ratio=0.0)
    r = ranked_on_mesh(alarms(["CELL-1-1", "CELL-1-2"], (0, 1)), down)
    agg = next(c for c in r.candidates if c.node_id == "AGG-1")
    assert dict(agg.matches)["backhaul"] == 1.0
    # the same alarms with traffic kept: nothing was cut off
    kept = ranked_on_mesh(alarms(["CELL-1-1", "CELL-1-2"], (0, 1)), {})
    assert dict(next(c for c in kept.candidates if c.node_id == "AGG-1").matches)["backhaul"] == 0.0
