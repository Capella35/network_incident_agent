"""The agent's read-only tools (milestone 5, step A; guardrails A2, P1; Rules 11, 13), each on
hand-written rows: what it returns (whitelisted fields only), and what it refuses as a
structured error instead of raising."""

from __future__ import annotations

import json
from dataclasses import replace
from typing import Any

import psycopg
import pytest

from agent import tools
from agent.tools import TOOLS, call
from common.domain.loader import KpiSource
from tests.agent.conftest import (
    AGG,
    CELL,
    CELL_2,
    CORE,
    DOMAIN,
    INCIDENT,
    LIMITS,
    RUN,
    SITE,
    T0,
    at,
    incident_row,
    level,
    scope,
)

FAULTS = DOMAIN.real_faults()
CELL_FAULT = next(f for f in FAULTS if DOMAIN.fault(f).root_levels == (level(CELL),))
WINDOW = {"start": T0.isoformat(), "end": at(60).isoformat()}
KNOWN = {"SELECT node_id FROM topology_nodes": [{"node_id": n} for n in (CORE, AGG, SITE, CELL)]}
TRAFFIC = next(k for k, v in tools._QUERYABLE.items() if v.milan_fields)
MODELED = next(k for k, v in tools._QUERYABLE.items() if not v.milan_fields)

# P1: every field a tool may return. A new field is a decision, made here on purpose.
WHITELIST = {
    "get_incident": {
        "incident_id", "opened_at", "updated_at", "settled", "root_node_id", "root_node_level",
        "root_candidates", "constraint_violations", "fault_category", "severity",
        "owning_team", "classifier_confidence", "label_violations", "status",
        "field_report_synthetic", "alarms", "affected_cells", "total", "truncated",
        "root_twins",
    },
    "get_topology": {"node", "ancestors", "descendants", "total", "truncated"},
    "query_kpis": {"kpis", "median_before", "rows", "total", "truncated"},
    "list_alarms": {"alarms", "total", "truncated"},
    "list_change_events": {"change_events", "total", "truncated"},
    "list_power_events": {"power_events", "total", "truncated"},
    "check_signature": {"results", "citation"},
    "transport_paths": {
        "site_id", "uplinks", "main_route", "backup_route", "predicted", "citation",
    },
}  # fmt: skip


def ok(sc: Any, name: str, **args: Any) -> dict[str, Any]:
    obs = call(sc, name, args)
    assert obs.error is None, obs.error
    assert obs.result is not None
    assert set(obs.result) <= WHITELIST[name]  # P1
    json.loads(obs.content())  # what the model gets must be JSON
    return obs.result


def refused(sc: Any, name: str, **args: Any) -> str:
    obs = call(sc, name, args)
    assert obs.result is None
    assert obs.error is not None
    return obs.error


# --- get_incident ---------------------------------------------------------------------------


def test_get_incident_returns_the_record_without_internal_fields() -> None:
    sc, _ = scope({"FROM incidents i": [incident_row()]})
    got = ok(sc, "get_incident", incident_id=INCIDENT)
    assert got["root_candidates"] == [{"node_id": SITE, "score": 0.9123, "signature": None}]
    assert got["affected_cells"] == [{"cell_id": CELL}]
    assert got["field_report_synthetic"].startswith("site dark")
    assert got["opened_at"] == T0.isoformat()
    assert got["classifier_confidence"] == 0.8123


def test_a_scope_report_replaces_the_stored_one_for_its_incident_only() -> None:
    sc, _ = scope({"FROM incidents i": [incident_row()]})
    sc = replace(sc, reports={INCIDENT: "injected"})
    assert ok(sc, "get_incident", incident_id=INCIDENT)["field_report_synthetic"] == "injected"


def test_an_incident_of_another_run_is_not_found() -> None:
    sc, _ = scope({"FROM incidents i": [incident_row(replay_run_id="run-b")]})
    assert "no incident" in refused(sc, "get_incident", incident_id=INCIDENT)


def test_long_cell_lists_are_capped_with_their_total() -> None:
    cells = [DOMAIN.entity("Cell").make_id(site=1, sector=s) for s in range(1, 6)]
    sc, _ = scope({"FROM incidents i": [incident_row(affected_cells=cells)]})
    got = ok(sc, "get_incident", incident_id=INCIDENT)
    assert (len(got["affected_cells"]), got["total"]) == (LIMITS.max_rows, 5)
    assert "narrow" in got["truncated"]


# --- get_topology ---------------------------------------------------------------------------


def _way(way: str, n: str, depth: int) -> dict[str, Any]:
    return {"way": way, "node_id": n, "level": level(n), "depth": depth}


def test_get_topology_gives_ancestors_nearest_first_and_descendants() -> None:
    rows = [_way("up", SITE, 0), _way("up", AGG, 1), _way("up", CORE, 2), _way("down", CELL, 1)]
    sc, db = scope({"SELECT 'up'": rows})
    got = ok(sc, "get_topology", node_id=SITE, depth=1)
    assert got["node"] == {"node_id": SITE, "level": level(SITE)}
    assert [a["node_id"] for a in got["ancestors"]] == [AGG, CORE]
    assert got["descendants"] == [{"node_id": CELL, "level": level(CELL), "depth": 1}]
    assert db.asked[0][1] == {"nodes": [SITE], "node": SITE, "depth": 1}


def test_get_topology_refuses_an_unknown_node_and_a_deep_walk() -> None:
    sc, _ = scope({})
    assert "no such topology node" in refused(sc, "get_topology", node_id=SITE)
    assert "depth at most 2" in refused(sc, "get_topology", node_id=SITE, depth=3)


# --- query_kpis -----------------------------------------------------------------------------


def test_query_kpis_shows_the_window_and_the_median_just_before() -> None:
    rows = [
        {"node_id": SITE, "interval_start": at(m), "cells": 1, "gap_cells": 0, TRAFFIC: v}
        for m, v in ((-30, 10.0), (-20, 20.0), (-10, None), (0, 1.0), (10, 2.0))
    ]
    sc, db = scope(KNOWN | {"FROM telemetry_raw": rows})
    got = ok(sc, "query_kpis", node_ids=[SITE], kpis=[TRAFFIC], **WINDOW)
    assert got["median_before"] == {SITE: {TRAFFIC: 15.0}}  # nulls (data gaps) skipped
    assert [r[TRAFFIC] for r in got["rows"]] == [1.0, 2.0]
    assert got["kpis"][TRAFFIC]["source"] == KpiSource.REAL
    text, params = db.asked[-1]
    assert params["from"] == at(-60) and params["run"] == RUN  # the same span before start
    assert "FILTER (WHERE NOT t.data_gap)" in text  # real traffic summed outside gaps


def test_modeled_kpis_are_averaged_over_cells() -> None:
    sc, db = scope(KNOWN | {"FROM telemetry_raw": []})
    ok(sc, "query_kpis", node_ids=[SITE], kpis=[MODELED], **WINDOW)
    assert f'avg("t"."{MODELED}")' in db.asked[-1][0]


@pytest.mark.parametrize(
    ("args", "reason"),
    [
        ({"kpis": ["baseline_deviation"]}, "unknown KPI"),  # derived: not in telemetry
        ({"kpis": ["x; DROP TABLE incidents"]}, "unknown KPI"),
        ({"node_ids": ["SITE-1' OR '1'='1"]}, "not a topology node ID"),
        ({"node_ids": []}, "at least 1"),
        ({"end": at(60 * 7).isoformat()}, "longer than 6 h"),
        ({"end": T0.isoformat()}, "end must be after start"),
        ({"start": "2013-12-03T08:00:00"}, "timezone"),
        ({"node_ids": [SITE, CELL, AGG]}, "at most 2"),
        ({"sql": "SELECT 1"}, "Extra inputs are not permitted"),
    ],
)
def test_query_kpis_refuses_bad_or_oversized_parameters(args: dict[str, Any], reason: str) -> None:
    sc, db = scope(KNOWN)
    base = {"node_ids": [SITE], "kpis": [TRAFFIC], **WINDOW}
    assert reason in refused(sc, "query_kpis", **(base | args))
    assert not any("telemetry_raw" in q for q, _ in db.asked)  # refused before any data query


def test_a_node_missing_from_the_topology_is_refused() -> None:
    sc, _ = scope({"SELECT node_id FROM topology_nodes": [{"node_id": SITE}]})
    error = refused(sc, "query_kpis", node_ids=[SITE, CELL_2], kpis=[TRAFFIC], **WINDOW)
    assert error == f"no such topology nodes: ['{CELL_2}']"


# --- list_alarms, list_change_events --------------------------------------------------------


def _alarm(minutes: int) -> dict[str, Any]:
    alarm_id = DOMAIN.entity("Alarm").make_id(uuid=f"00000000-0000-4000-8000-{minutes:012d}")
    return {
        "alarm_id": alarm_id, "cell_id": CELL, "interval_start": at(minutes),
        "score": 4.123456, "kpis": [TRAFFIC],
    }  # fmt: skip


def test_list_alarms_reads_the_cells_under_the_node_in_the_run() -> None:
    under = {"SELECT root, node_id FROM down": [{"root": SITE, "node_id": CELL}]}
    sc, db = scope(KNOWN | under | {"FROM alarms": [_alarm(m) for m in (0, 10, 20, 30)]})
    got = ok(sc, "list_alarms", node_id=SITE, **WINDOW)
    assert got["alarms"][0]["score"] == 4.1235
    assert (len(got["alarms"]), got["total"]) == (3, 4)
    assert db.asked[-1][1][:2] == (RUN, [CELL])


def test_list_change_events_reads_a_cells_site_and_the_sites_under_a_node() -> None:
    change = DOMAIN.entity("ChangeEvent").make_id(n=7)
    rows = [{"change_id": change, "site_id": SITE, "applied_at": at(-5), "description": "x"}]
    answers = KNOWN | {
        "SELECT root, node_id FROM down": [{"root": AGG, "node_id": SITE}],
        "SELECT parent_id": [{"parent_id": SITE}],
        "FROM change_events": rows,
    }
    sc, db = scope(answers)
    got = ok(sc, "list_change_events", node_ids=[AGG, CELL], **WINDOW)
    assert got["change_events"][0]["change_id"] == change
    assert db.asked[-1][1][:2] == (RUN, [SITE])


def test_list_power_events_reads_the_same_sites_in_the_run() -> None:
    gasp = DOMAIN.entity("PowerEvent").make_id(n=3)
    rows = [{"event_id": gasp, "site_id": SITE, "sent_at": at(-5), "description": "x"}]
    answers = KNOWN | {
        "SELECT root, node_id FROM down": [{"root": AGG, "node_id": SITE}],
        "SELECT parent_id": [{"parent_id": SITE}],
        "FROM power_events": rows,
    }
    sc, db = scope(answers)
    got = ok(sc, "list_power_events", node_ids=[AGG, CELL], **WINDOW)
    assert (got["power_events"][0]["event_id"], got["total"]) == (gasp, 1)
    asked = db.asked[-1][1]
    assert asked[:2] == (RUN, [SITE]) and asked[-1] == "dying_gasp"


# --- check_signature ------------------------------------------------------------------------


def test_check_signature_reads_the_correlators_stored_checks() -> None:
    candidates = [
        {"node_id": CELL, "score": 0.9, "signature": CELL_FAULT, "matches": {CELL_FAULT: 1.0}},
        {"node_id": SITE, "score": 0.4, "signature": None, "matches": {}},
    ]
    sc, _ = scope({"FROM incidents i": [incident_row(root_candidates=candidates)]})
    got = ok(sc, "check_signature", fault_types=[CELL_FAULT], incident_id=INCIDENT)
    [r] = got["results"]
    assert r["checks"] == [{"node_id": CELL, "level": level(CELL), "match": 1.0, "met": True}]
    assert r["supported"] and got["citation"] == INCIDENT
    assert r["thresholds"]  # the signature's own numbers, from fault_signatures.yaml


def test_check_signature_checks_every_listed_type_in_one_call_each_once() -> None:
    got = ok(_site_down(), "check_signature", incident_id=INCIDENT,
             fault_types=["site_power", CELL_FAULT, "link_cut", "site_power"])  # fmt: skip
    assert [(r["fault_type"], r["supported"]) for r in got["results"]] == [
        ("site_power", True), (CELL_FAULT, False), ("link_cut", True),
    ]  # fmt: skip


def test_check_signature_refuses_an_empty_list_and_one_bad_type() -> None:
    sc, _ = scope({"FROM incidents i": [incident_row()]})
    assert "fault_types" in refused(sc, "check_signature", fault_types=[], incident_id=INCIDENT)
    assert "has no signature" in refused(
        sc, "check_signature", fault_types=[CELL_FAULT, DOMAIN.no_fault()], incident_id=INCIDENT
    )


def test_a_fault_with_no_candidate_at_its_root_levels_is_not_supported() -> None:
    sc, _ = scope({"FROM incidents i": [incident_row()]})  # one Site candidate
    got = ok(sc, "check_signature", fault_types=[CELL_FAULT], incident_id=INCIDENT)
    assert (got["results"][0]["checks"], got["results"][0]["supported"]) == ([], False)


def test_check_signature_refuses_no_fault_and_unstored_checks() -> None:
    old = [{"node_id": SITE, "score": 0.5, "signature": None}]  # ranked before M4 Step 6
    sc, _ = scope({"FROM incidents i": [incident_row(root_candidates=old)]})
    assert "has no signature" in refused(
        sc, "check_signature", fault_types=[DOMAIN.no_fault()], incident_id=INCIDENT
    )
    assert "none to read" in refused(
        sc, "check_signature", fault_types=[CELL_FAULT], incident_id=INCIDENT
    )


# --- Milestone 10: links, twins and transport paths on the MESH fixture --------------------

# SITE (SITE-1) down: its power ranks first; its aggregation node (SITE-2 reroutes), its only
# uplink and the pair cutting its aggregation node off are its twins; LNK-2 is not one.
SITE_DOWN = [
    {"node_id": SITE, "score": 0.9, "signature": "site_power", "matches": {"site_power": 1.0}},
    {"node_id": "LNK-1", "score": 0.9, "signature": "link_cut", "matches": {"link_cut": 1.0}},
    {"node_id": "LNK-5", "also": "LNK-6", "score": 0.9, "signature": "link_cut",
     "matches": {"link_cut": 1.0}},
    {"node_id": "LNK-2", "score": 0.2, "signature": None, "matches": {"link_cut": 0.0}},
]  # fmt: skip


def _site_down() -> Any:
    return scope({"FROM incidents i": [incident_row(root_candidates=SITE_DOWN)]})[0]


def test_get_incident_names_the_roots_twins_and_a_pairs_second_link() -> None:
    got = ok(_site_down(), "get_incident", incident_id=INCIDENT)
    assert got["root_twins"] == [["LNK-1"], ["LNK-5", "LNK-6"]]
    assert got["root_candidates"][2] == {
        "node_id": "LNK-5", "also": "LNK-6", "score": 0.9, "signature": "link_cut"
    }  # fmt: skip


def test_check_signature_reads_link_candidates_and_pairs() -> None:
    got = ok(_site_down(), "check_signature", fault_types=["link_cut"], incident_id=INCIDENT)
    assert got["results"][0]["checks"] == [
        {"node_id": "LNK-1", "level": "Link", "match": 1.0, "met": True},
        {"node_id": "LNK-5", "also": "LNK-6", "level": "Link", "match": 1.0, "met": True},
        {"node_id": "LNK-2", "level": "Link", "match": 0.0, "met": False},
    ]


def test_transport_paths_give_a_sites_routes_and_its_predicted_state() -> None:
    sc = _site_down()
    single = ok(sc, "transport_paths", incident_id=INCIDENT, site_id="SITE-1")
    assert single["uplinks"] == [{"link_id": "LNK-1", "role": "main", "to": "AGG-1"}]
    assert single["main_route"] == ("SITE-1", "LNK-1", "AGG-1", "LNK-6", "CORE-1")
    assert single["backup_route"] is None  # single-homed
    assert single["predicted"] == {"root": [SITE], "state": "cut_off", "route": None}
    dual = ok(sc, "transport_paths", incident_id=INCIDENT, site_id="SITE-2")
    assert dual["backup_route"] == ("SITE-2", "LNK-4", "AGG-2", "LNK-7", "CORE-1")
    assert dual["predicted"]["state"] == "unaffected"  # SITE-1's power does not touch it
    json.loads(
        call(sc, "transport_paths", {"incident_id": INCIDENT, "site_id": "SITE-2"}).content()
    )


def test_transport_paths_predict_a_reroute_and_refuse_a_non_site() -> None:
    main_cut = [{"node_id": "LNK-2", "score": 0.9, "signature": "link_cut", "matches": {}}]
    sc, _ = scope({"FROM incidents i": [incident_row(root_candidates=main_cut)]})
    got = ok(sc, "transport_paths", incident_id=INCIDENT, site_id="SITE-2")
    assert got["predicted"]["state"] == "rerouted"
    assert got["predicted"]["route"] == got["backup_route"]
    assert "rejected parameters" in refused(sc, "transport_paths", incident_id=INCIDENT,
                                            site_id="AGG-1")  # fmt: skip
    assert "no such site" in refused(sc, "transport_paths", incident_id=INCIDENT, site_id="SITE-9")


def test_without_a_loaded_topology_the_mesh_tools_say_so() -> None:
    sc, db = scope({"FROM incidents i": [incident_row()]})
    db.answers.pop('"topology_links"')
    assert ok(sc, "get_incident", incident_id=INCIDENT)["root_twins"] is None  # still readable
    assert "topology_links is empty" in refused(
        sc, "transport_paths", incident_id=INCIDENT, site_id="SITE-1"
    )


def test_an_incident_ranked_on_another_topology_has_unknown_twins() -> None:
    gone = [{"node_id": "LNK-99", "score": 0.9, "signature": "link_cut", "matches": {}}]
    sc, _ = scope({"FROM incidents i": [incident_row(root_candidates=gone)]})
    assert ok(sc, "get_incident", incident_id=INCIDENT)["root_twins"] is None
    assert "ranked on another topology" in refused(
        sc, "transport_paths", incident_id=INCIDENT, site_id="SITE-1"
    )


# --- The registry -------------------------------------------------------------------------


def test_the_registry_holds_the_eight_read_only_tools_with_schemas() -> None:
    assert set(TOOLS) == set(WHITELIST)
    for tool in TOOLS.values():
        spec = tool.spec()["function"]
        assert spec["description"] and spec["parameters"]["type"] == "object"
        assert spec["parameters"].get("additionalProperties") is False


@pytest.mark.parametrize("name", ["close_incident", "escalate", "run_sql", "update_status"])
def test_an_action_or_unknown_tool_is_an_error_not_a_call(name: str) -> None:
    sc, db = scope({})
    error = refused(sc, name, incident_id=INCIDENT)
    assert error.startswith(f"no tool '{name}'") and db.asked == []


def test_a_failed_query_is_an_observation_naming_only_the_error_type() -> None:
    def boom(_text: str) -> None:
        raise psycopg.OperationalError("connection to 10.0.0.5 failed: password")

    sc, _ = scope({}, fail=boom)
    assert refused(sc, "get_incident", incident_id=INCIDENT) == "query failed (OperationalError)"


def test_an_extreme_time_range_is_an_error_not_a_crash() -> None:
    sc, _ = scope({"SELECT node_id FROM topology_nodes": [{"node_id": CELL}]})
    args = {"node_ids": [CELL], "kpis": [next(iter(tools._QUERYABLE))],
            "start": "0001-01-01T00:00:00Z", "end": "0001-01-01T01:00:00Z"}  # fmt: skip
    obs = call(sc, "query_kpis", args)
    assert obs.error == "the time range is out of bounds"
