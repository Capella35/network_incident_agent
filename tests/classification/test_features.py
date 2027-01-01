"""`classification.features`: one hand-written incident per fault type (the planted fixtures of
`tests/correlation/conftest.py`) gives its expected feature row (milestone 4, step 3)."""

from __future__ import annotations

from datetime import timedelta
from typing import Any

import pytest

from classification import columns as col
from classification import features
from common.changes import ChangeEvent
from common.power import PowerEvent, PowerKind
from common.reports import ATTACH_MARGIN, FieldReport
from common.telemetry import INTERVAL
from correlation.rank import Inputs, evidence_lookback
from tests.correlation.conftest import (
    HOT,
    INDEX,
    SETTINGS,
    Override,
    alarm,
    alarms,
    correlated,
    correlated_on_mesh,
    each,
    evidence,
    inputs,
    mesh_inputs,
    t,
)

TWO_CELLS = ["CELL-1-1", "CELL-1-2"]
FALLING: Override = {(c, i): {"traffic_ratio": 0.9 - 0.1 * i} for c in TWO_CELLS for i in range(5)}
CHANGE = ChangeEvent("CHG-1", "SITE-1", t(-1))

# Each case: alarms, evidence overrides, change events, and the row's values that are not 0.0
# (statistics of the NORMAL evidence are written out: traffic 1.0, load 0.5, at baseline 1.0).
CASES: dict[str, tuple[Any, Override, tuple[ChangeEvent, ...], dict[str, float]]] = {
    "cell_outage": (
        alarms(["CELL-1-1"], range(3)),
        each(["CELL-1-1"], range(3), traffic_ratio=0.01),
        (),
        {
            "n_alarms": 3,
            "n_cells": 1,
            "n_sites": 1,
            "n_aggregation_nodes": 1,
            "duration_intervals": 3,
            "min_traffic_ratio": 0.01,
            "median_traffic_ratio": 0.01,
            "max_load_ratio": 0.5,
            "max_load_vs_baseline": 1.0,
            "onset_traffic_drop": 0.99,
            "root_is_Cell": 1.0,
            "match_cell_outage": 1.0,
        },
    ),
    "site_power": (
        alarms(TWO_CELLS, range(2)),
        each(TWO_CELLS, range(2), traffic_ratio=0.0),
        (),
        {
            "n_alarms": 4,
            "n_cells": 2,
            "n_sites": 1,
            "n_aggregation_nodes": 1,
            "duration_intervals": 2,
            "max_load_ratio": 0.5,
            "max_load_vs_baseline": 1.0,
            "onset_traffic_drop": 1.0,
            "root_is_Site": 1.0,
            "match_site_power": 1.0,
        },
    ),
    "backhaul": (  # every site under AGG-1 loses its traffic
        alarms([*TWO_CELLS, "CELL-2-1"], (0, 1)),
        each([*TWO_CELLS, "CELL-2-1"], (0, 1), traffic_ratio=0.0),
        (),
        {
            "n_alarms": 6,
            "n_cells": 3,
            "n_sites": 2,
            "n_aggregation_nodes": 1,
            "duration_intervals": 2,
            "min_traffic_ratio": 0.0,
            "median_traffic_ratio": 0.0,
            "max_load_ratio": 0.5,
            "max_load_vs_baseline": 1.0,
            "onset_traffic_drop": 1.0,
            "root_is_AggregationNode": 1.0,
            "match_backhaul": 1.0,
        },
    ),
    "congestion": (
        alarms(["CELL-1-1"], range(3)),
        each(["CELL-1-1"], range(3), **HOT),
        (),
        {
            "n_alarms": 3,
            "n_cells": 1,
            "n_sites": 1,
            "n_aggregation_nodes": 1,
            "duration_intervals": 3,
            "min_traffic_ratio": 1.3,
            "median_traffic_ratio": 1.3,
            "max_load_ratio": 0.95,
            "max_load_vs_baseline": 1.5,
            "onset_traffic_drop": -0.3,
            "onset_load_rise": 0.5,
            "root_is_Cell": 1.0,
            "match_congestion": 1.0,
        },
    ),
    "config_push": (
        alarms(TWO_CELLS, range(5)),
        FALLING,
        (CHANGE,),
        {
            "n_alarms": 10,
            "n_cells": 2,
            "n_sites": 1,
            "n_aggregation_nodes": 1,
            "duration_intervals": 5,
            "min_traffic_ratio": 0.5,
            "median_traffic_ratio": 0.7,
            "max_load_ratio": 0.5,
            "max_load_vs_baseline": 1.0,
            "onset_traffic_drop": 0.1,
            "minutes_since_change": 10.0,
            "change_seen": 1.0,
            "root_is_Site": 1.0,
            "match_config_push": 1.0,
        },
    ),
}


def expected_row(nonzero: dict[str, float]) -> dict[str, Any]:
    row: dict[str, Any] = dict.fromkeys(col.columns(), 0.0)
    return {**row, "minutes_since_change": None, **nonzero}


ALL_CELLS = ["CELL-1-1", "CELL-1-2", "CELL-2-1", "CELL-3-1"]
# On the MESH fixture (milestone 10): both core uplinks cut, every site isolated; the root is the
# pair of links, and the incident spans both aggregation nodes.
MESH_CASES: dict[str, tuple[Any, Override, tuple[ChangeEvent, ...], dict[str, float]]] = {
    "link_cut": (
        alarms(ALL_CELLS, (0, 1)),
        each(ALL_CELLS, (0, 1), traffic_ratio=0.0),
        (),
        {
            "n_alarms": 8,
            "n_cells": 4,
            "n_sites": 3,
            "n_aggregation_nodes": 2,
            "duration_intervals": 2,
            "max_load_ratio": 0.5,
            "max_load_vs_baseline": 1.0,
            "onset_traffic_drop": 1.0,
            "root_is_Link": 1.0,
            "match_backhaul": 1.0,
            "match_link_cut": 1.0,
        },
    ),
}


@pytest.mark.parametrize("fault_type", sorted(CASES) + sorted(MESH_CASES))
def test_each_fault_type_gives_its_expected_row(fault_type: str) -> None:
    on_mesh = fault_type in MESH_CASES
    storm, overrides, changes, nonzero = {**CASES, **MESH_CASES}[fault_type]
    if on_mesh:
        c, case_inputs = correlated_on_mesh(storm, overrides), mesh_inputs(overrides)
    else:
        c, case_inputs = correlated(storm, overrides, changes), inputs(overrides, changes)
    row = features.incident_features(c, case_inputs, [])
    assert row.pop(col.KEY) == c.incident.incident_id
    assert row.pop(col.REPORT_TEXT) == ""
    root = c.ranking.root
    assert (row.pop(col.ROOT_LEVEL), row.pop(col.ROOT_SIGNATURE)) == (
        root.level,
        fault_type,
    )
    assert row[f"root_is_{root.level}"] == 1.0
    assert row == pytest.approx(expected_row(nonzero))


def test_every_real_fault_type_has_a_case_and_a_match_column() -> None:
    matches = {c.removeprefix("match_") for c in col.columns() if c.startswith("match_")}
    assert matches == {*CASES, *MESH_CASES}


def test_reports_attach_by_site_and_time_in_order() -> None:
    storm, overrides, changes, _ = CASES["site_power"]
    later = FieldReport("RPT-2", "SITE-1", t(1), "customers say no service")
    first = FieldReport("RPT-1", "SITE-1", t(0) - ATTACH_MARGIN, "calls dropping")
    elsewhere = FieldReport("RPT-3", "SITE-2", t(0), "slow data")
    too_early = FieldReport("RPT-4", "SITE-1", t(0) - ATTACH_MARGIN - timedelta(minutes=1), "x")
    row = features.incident_features(
        correlated(storm, overrides, changes),
        inputs(overrides),
        [later, elsewhere, too_early, first],
    )
    assert (row["n_reports"], row[col.REPORT_TEXT]) == (
        2,
        "calls dropping\ncustomers say no service",
    )


def test_a_change_after_the_first_alarm_or_on_another_site_is_not_counted() -> None:
    storm, overrides, _, _ = CASES["config_push"]
    late = ChangeEvent("CHG-2", "SITE-1", t(1))
    other_site = ChangeEvent("CHG-3", "SITE-2", t(-1))
    c = correlated(storm, overrides, (late, other_site))
    row = features.incident_features(c, inputs(overrides, (late, other_site)), [])
    assert row["minutes_since_change"] is None


def test_a_harmless_change_before_a_sudden_fault_is_not_counted() -> None:
    """A decoy change on the site just before a site power loss: no decline follows it (traffic
    drops at once and stays down), so it is not the incident's change."""
    storm, overrides, _, _ = CASES["site_power"]
    decoy = (ChangeEvent("CHG-9", "SITE-1", t(-1)),)
    row = features.incident_features(
        correlated(storm, overrides, decoy), inputs(overrides, decoy), []
    )
    assert row["minutes_since_change"] is None
    assert row[col.CHANGE_SEEN] == 1.0  # but it is a change event on the site, for the constraint


def test_a_change_counts_only_within_the_evidence_lookback() -> None:
    storm, overrides, _, _ = CASES["config_push"]
    lookback = evidence_lookback() // INTERVAL  # intervals before the first alarm, t(0)
    for at, minutes in ((-lookback, lookback * 10.0), (-lookback - 1, None)):
        change = (ChangeEvent("CHG-1", "SITE-1", t(at)),)
        row = features.incident_features(
            correlated(storm, overrides, change), inputs(overrides, change), []
        )
        assert row["minutes_since_change"] == minutes


def test_gasp_seen_needs_a_gasp_as_a_site_of_the_incident_lost_service() -> None:
    storm, overrides, _, _ = CASES["site_power"]  # SITE-1 loses service at t(0)
    cases = [
        ((), 0.0),
        ((PowerEvent("PWR-1", "SITE-1", t(0)),), 1.0),
        ((PowerEvent("PWR-1", "SITE-1", t(-3)),), 0.0),  # hours before: another event
        ((PowerEvent("PWR-1", "SITE-2", t(0)),), 0.0),  # another site
    ]
    for power, seen in cases:
        with_power = Inputs(INDEX, evidence(overrides), (), SETTINGS, power)
        c = correlated(storm, overrides)
        assert features.incident_features(c, with_power, [])[col.GASP_SEEN] == seen


def test_a_battery_alarm_is_no_gasp_seen() -> None:
    storm, overrides, _, _ = CASES["site_power"]  # SITE-1 loses service at t(0) and is the root
    alarm_sent = (PowerEvent("PWR-1", "SITE-1", t(0), PowerKind.ON_BATTERY),)
    with_power = Inputs(INDEX, evidence(overrides), (), SETTINGS, alarm_sent)
    row = features.incident_features(correlated(storm, overrides), with_power, [])
    assert row[col.GASP_SEEN] == 0.0


def test_a_site_that_only_degraded_has_no_gasp_seen() -> None:
    storm, overrides, changes, _ = CASES["config_push"]
    gasp = (PowerEvent("PWR-1", "SITE-1", t(0)),)
    with_power = Inputs(INDEX, evidence(overrides), changes, SETTINGS, gasp)
    row = features.incident_features(correlated(storm, overrides, changes), with_power, [])
    assert row[col.GASP_SEEN] == 0.0


def test_statistics_are_null_without_evidence() -> None:
    c = correlated([alarm("CELL-1-1", 0)], {})
    gaps = inputs(each(["CELL-1-1"], range(-5, 1), traffic_ratio=None))  # type: ignore[arg-type]
    row = features.incident_features(c, gaps, [])
    stats = ("min_traffic_ratio", "max_load_ratio", "onset_traffic_drop", "onset_load_rise")
    assert [row[k] for k in stats] == [None] * 4  # gap rows leave the load statistics too


def test_frame_has_one_typed_row_per_incident() -> None:
    storm, overrides, changes, _ = CASES["cell_outage"]
    c = correlated(storm, overrides, changes)
    out = features.frame([c, c], inputs(overrides), [])
    assert out.schema == col.schema()
    assert out.columns[-3:] == [col.REPORT_TEXT, col.ROOT_LEVEL, col.ROOT_SIGNATURE]
    assert out.height == 2
    assert features.frame([], inputs({}), []).columns == out.columns
