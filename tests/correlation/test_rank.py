"""`correlation.rank`: one hand-written incident per fault type, its planted root ranked #1
(milestone 3, step 3), on the small SYNTHETIC topology of `tests/correlation/conftest.py`.
Evidence is written directly (`evidence.COLUMNS`): traffic 1.0, load 0.5, load at baseline,
unless a fixture says otherwise."""

from __future__ import annotations

from collections.abc import Iterable

import polars as pl
import pytest

from common.alarms import AlarmMessage
from common.changes import ChangeEvent
from common.domain.signatures import Predicate
from correlation.evidence import COLUMNS
from correlation.rank import PREDICATES, Candidate, Inputs, Ranking, rank, violations
from tests.correlation.conftest import SETTINGS, alarm, correlate, t
from tests.factories import INDEX

NORMAL = {"traffic_ratio": 1.0, "load_ratio": 0.5, "load_vs_baseline": 1.0}
SITE, CELL = INDEX.site_type, INDEX.cell_type

Override = dict[tuple[str, int], dict[str, float]]


def evidence(overrides: Override, intervals: Iterable[int] = range(-2, 8)) -> pl.DataFrame:
    """Every cell of INDEX at every interval: NORMAL, with `(cell, i)` overrides."""
    rows = [
        {"cell_id": c, "interval_start": t(i), **NORMAL, **overrides.get((c, i), {})}
        for c in INDEX.of_type(CELL)
        for i in intervals
    ]
    return pl.DataFrame(rows).select(COLUMNS)


def ranked(
    alarms: list[AlarmMessage], overrides: Override, changes: tuple[ChangeEvent, ...] = ()
) -> Ranking:
    (incident,) = correlate(alarms)
    return rank(incident, alarms, Inputs(INDEX, evidence(overrides), changes, SETTINGS))


def each(cells: Iterable[str], intervals: Iterable[int], **values: float) -> Override:
    return {(c, i): values for c in cells for i in intervals}


def alarms(cells: Iterable[str], intervals: Iterable[int]) -> list[AlarmMessage]:
    return [alarm(c, i) for c in cells for i in intervals]


def test_cell_outage_ranks_the_cell_first() -> None:
    r = ranked(
        alarms(["CELL-1-1"], range(3)),
        each(["CELL-1-1"], range(3), traffic_ratio=0.01),
    )
    assert (r.root.node_id, r.root.signature) == ("CELL-1-1", "cell_outage")
    assert [c.node_id for c in r.candidates] == ["CELL-1-1", "SITE-1", "AGG-1", "CORE-1"]
    assert r.root.as_json() == {"node_id": "CELL-1-1", "score": 3.0, "signature": "cell_outage"}
    assert r.violations == ()


def test_site_power_ranks_the_site_first() -> None:
    cells = ["CELL-1-1", "CELL-1-2"]
    r = ranked(alarms(cells, range(2)), each(cells, range(2), traffic_ratio=0.0))
    assert (r.root.node_id, r.root.signature) == ("SITE-1", "site_power")
    assert r.violations == ()


def test_backhaul_ranks_the_aggregation_node_first() -> None:
    cells = ["CELL-1-1", "CELL-1-2", "CELL-2-1"]
    r = ranked(alarms(cells, (0, 1)), {})
    assert (r.root.node_id, r.root.signature) == ("AGG-1", "backhaul")
    assert r.violations == ()


def test_congestion_on_one_cell_ranks_the_cell_first() -> None:
    hot = each(["CELL-1-1"], range(3), load_ratio=0.95, load_vs_baseline=1.5, traffic_ratio=1.3)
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


def test_an_incident_matching_no_signature_records_the_violation() -> None:
    r = ranked([alarm("CELL-1-1", 0)], {})  # an alarm on normal telemetry: a false alarm
    assert (r.root.node_id, r.root.signature) == ("CELL-1-1", None)
    assert r.violations == ("root CELL-1-1 (Cell) matches no fault type's signature",)


def test_constraints_on_a_given_root() -> None:
    cells = ["CELL-1-1", "CELL-1-2"]
    alarms = [alarm(c, 0) for c in cells]
    (incident,) = correlate(alarms)
    inputs = Inputs(INDEX, evidence({}), (), SETTINGS)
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
        "affected cells not under root CELL-3-1: ['CELL-1-1', 'CELL-1-2']",
    )
    after = Inputs(INDEX, evidence({}), (ChangeEvent("CHG-1", "SITE-1", t(-1)),), SETTINGS)
    assert violations(no_change, incident, after) == ()


def test_every_predicate_is_implemented() -> None:
    assert set(PREDICATES) == set(Predicate)


def test_alarms_must_be_the_incidents() -> None:
    alarms = [alarm("CELL-1-1", 0)]
    (incident,) = correlate(alarms)
    with pytest.raises(ValueError, match="not the incident's alarms"):
        rank(incident, [alarm("CELL-1-2", 0)], Inputs(INDEX, evidence({}), (), SETTINGS))
