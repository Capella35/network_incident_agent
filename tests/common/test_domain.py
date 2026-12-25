from __future__ import annotations

from pathlib import Path

import pytest

from common.domain import DomainError, load_domain, load_domain_from
from common.domain.loader import Fault, Severity, parse_named
from tests.common.conftest import replace_once


def test_project_domain_loads() -> None:
    d = load_domain()
    assert [e.name for e in d.topology_types()] == ["Core", "AggregationNode", "Site", "Cell"]
    assert d.kpi("latency_ms").unit == "ms"
    assert d.team("transport").name == "Transport"


@pytest.mark.parametrize(
    ("entity", "good", "bad"),
    [
        ("Core", "CORE-1", "core-1"),
        ("AggregationNode", "AGG-12", "AGG-"),
        ("Site", "SITE-7", "SITE-7a"),
        ("Cell", "CELL-7-2", "CELL-SITE-7-2"),
        ("Incident", "INC-123e4567-e89b-12d3-a456-426614174000", "INC-123"),
        ("ChangeEvent", "CHG-3", "CHG-x"),
        ("Link", "LNK-4", "LINK-4"),
        ("PowerEvent", "PWR-2", "PWR-"),
    ],
)
def test_id_patterns(entity: str, good: str, bad: str) -> None:
    ent = load_domain().entity(entity)
    assert ent.matches(good)
    assert not ent.matches(bad)


def test_make_id() -> None:
    d = load_domain()
    assert d.entity("Cell").make_id(site=4, sector=2) == "CELL-4-2"
    assert d.entity("AggregationNode").make_id(n=3) == "AGG-3"
    with pytest.raises(ValueError, match="not a valid"):
        d.entity("Site").make_id(n="x")


def test_real_faults_and_the_no_fault_label() -> None:
    d = load_domain()
    real = d.real_faults()
    assert real == sorted(real)
    assert all(d.fault(n).is_real for n in real)
    assert not d.fault(d.no_fault()).is_real
    assert {*real, d.no_fault()} == set(d.faults)


def test_parent_relation() -> None:
    rel = load_domain().parent_relation("Cell")
    assert (rel.name, rel.src, rel.dst) == ("parent_of", "Site", "Cell")


def test_rejects_template_not_matching_pattern(domain_copy: Path) -> None:
    replace_once(domain_copy / "entities.yaml", "id_template: 'SITE-{n}'", "id_template: 'ST-{n}'")
    with pytest.raises(DomainError, match="id_template"):
        load_domain_from(domain_copy)


def test_real_kpis_map_to_milan_fields() -> None:
    d = load_domain()
    assert d.kpi("traffic_voice").milan_fields == ("call_in", "call_out")


def test_unknown_lookups_raise() -> None:
    d = load_domain()
    with pytest.raises(KeyError):
        d.kpi("throughput")
    with pytest.raises(KeyError):
        d.entity("Router")


def test_domain_is_immutable() -> None:
    from pydantic import ValidationError

    with pytest.raises(ValidationError):
        load_domain().kpi("latency_ms").unit = "s"  # type: ignore[misc]


def test_rejects_duplicate_kpi(domain_copy: Path) -> None:
    replace_once(domain_copy / "kpis.yaml", "name: traffic_sms", "name: traffic_voice")
    with pytest.raises(DomainError, match="duplicate KPI"):
        load_domain_from(domain_copy)


def test_rejects_unknown_unit(domain_copy: Path) -> None:
    replace_once(domain_copy / "kpis.yaml", "unit: ms", "unit: seconds")
    with pytest.raises(DomainError):
        load_domain_from(domain_copy)


def test_rejects_unknown_milan_field(domain_copy: Path) -> None:
    replace_once(domain_copy / "kpis.yaml", "milan_fields: [internet]", "milan_fields: [lte_prb]")
    with pytest.raises(DomainError, match="unknown Milan fields"):
        load_domain_from(domain_copy)


def test_rejects_unanchored_id_pattern(domain_copy: Path) -> None:
    replace_once(domain_copy / "entities.yaml", "'^SITE-[0-9]+$'", "'SITE-[0-9]+'")
    with pytest.raises(DomainError, match="anchored"):
        load_domain_from(domain_copy)


def test_rejects_unknown_parent(domain_copy: Path) -> None:
    replace_once(domain_copy / "entities.yaml", "parent: Site", "parent: Tower")
    with pytest.raises(DomainError, match="unknown parent"):
        load_domain_from(domain_copy)


def test_rejects_bad_topology_level(domain_copy: Path) -> None:
    replace_once(domain_copy / "entities.yaml", "topology_level: 3", "topology_level: 5")
    with pytest.raises(DomainError, match="topology_level"):
        load_domain_from(domain_copy)


def test_rejects_unknown_relation_end(domain_copy: Path) -> None:
    replace_once(domain_copy / "entities.yaml", "dst: Incident", "dst: Ticket")
    with pytest.raises(DomainError, match="unknown entity"):
        load_domain_from(domain_copy)


# --- fault types (faults.yaml) ------------------------------------------------------------


def test_fault_types_load_with_roots_severities_teams() -> None:
    d = load_domain()
    assert set(d.faults) == {
        "cell_outage",
        "site_power",
        "backhaul",
        "congestion",
        "config_push",
        "link_cut",
        "no_fault",
    }
    cut = d.fault("link_cut")
    assert (cut.root_levels, cut.severities, cut.team) == (("Link",), ("major",), "transport")
    backhaul = d.fault("backhaul")
    assert (backhaul.root_levels, backhaul.severities, backhaul.team) == (
        ("AggregationNode",),
        ("critical",),
        "transport",
    )
    assert d.fault("congestion").root_levels == ("Cell", "Site")
    assert d.fault("config_push").needs_change_event
    assert [f.name for f in d.faults.values() if f.power_loss] == ["site_power"]
    none = d.fault("no_fault")
    assert (none.root_levels, none.severities, none.team, none.is_real) == ((), (), None, False)
    assert list(Severity) == ["minor", "major", "critical"]  # ordered, lowest first


def test_severity_at_a_root_level() -> None:
    d = load_domain()
    assert d.fault("congestion").severity_at("Cell") is Severity.MINOR
    assert d.fault("congestion").severity_at("Site") is Severity.MAJOR
    assert d.fault("congestion").severity_at("AggregationNode") is None  # never rooted there
    assert d.fault("backhaul").severity_at("Cell") is Severity.CRITICAL  # one severity: always
    assert d.fault("no_fault").severity_at("Cell") is None


def test_unknown_fault_raises() -> None:
    with pytest.raises(KeyError, match="unknown fault type"):
        load_domain().fault("cosmic_rays")


@pytest.mark.parametrize(
    ("old", "new", "match"),
    [
        ("root_levels: [AggregationNode]", "root_levels: [Router]", "not in the topology"),
        ("team: transport", "team: noc", "unknown team"),
        ("severities: [critical]", "severities: [catastrophic]", "severities"),
        ("team: transport", "team: null", "all or none"),
        ("root_levels: [Cell, Site]", "root_levels: [Cell, Cell]", "duplicate root_levels"),
        ("severities: [minor, major]", "severities: [major, major]", "duplicate severities"),
        ("  backhaul:\n", "  backhaul:\n    name: cell_outage\n", "must not set 'name'"),
        ("    team: null", "    team: null\n    needs_change_event: true", "only for a real fault"),
        ("    team: null", "    team: null\n    power_loss: true", "only for a real fault"),
        ("severity_by_level: {Cell: minor, Site: major}", "", "severity_by_level must map"),
        ("{Cell: minor, Site: major}", "{Cell: minor, Site: minor}", "severity_by_level must map"),
        ("{Cell: minor, Site: major}", "{Cell: minor, Core: major}", "severity_by_level must map"),
        (
            "    team: transport",
            "    team: transport\n    severity_by_level: {AggregationNode: critical}",
            "only with several severities",
        ),
    ],
)
def test_rejects_bad_fault_definitions(domain_copy: Path, old: str, new: str, match: str) -> None:
    replace_once(domain_copy / "faults.yaml", old, new)
    with pytest.raises(DomainError, match=match):
        load_domain_from(domain_copy)


def test_severity_orders_by_rank_not_alphabet() -> None:
    assert Severity.MINOR < Severity.MAJOR < Severity.CRITICAL
    assert max(load_domain().fault("congestion").severities) is Severity.MAJOR
    assert sorted([Severity.CRITICAL, Severity.MINOR]) == [Severity.MINOR, Severity.CRITICAL]
    assert Severity.MINOR == "minor"  # still the YAML string


def test_list_shaped_section_is_a_clear_error() -> None:
    with pytest.raises(ValueError, match="must be a mapping"):
        parse_named({"faults": [{"name": "cell_outage"}]}, "faults", Fault)


def test_lifecycle_follows_the_human_gate_diagram() -> None:
    life = load_domain().lifecycle
    assert life.initial == "open"
    moves = {name: (set(a.from_), a.to) for name, a in life.actions.items()}
    assert moves == {
        "approve": ({"open", "corrected"}, "approved"),
        "correct": ({"open", "corrected"}, "corrected"),
        "close": ({"approved"}, "closed"),
        "escalate": ({"open"}, "escalated"),
    }  # closed and escalated are final in v1
    assert life.correcting() == ["correct"]
    assert life.actions_from("open") == ["approve", "correct", "escalate"]
    assert life.actions_from("closed") == []


@pytest.mark.parametrize(
    ("old", "new", "match"),
    [
        ("to: closed}", "to: archived}", "unknown states"),
        (
            "states: [open, approved, corrected, closed, escalated]",
            "states: [open, approved, corrected, closed, escalated, open]",
            "duplicate states",
        ),
        ("  escalate: {from: [open], to: escalated}\n", "", "no action leads to"),
        ("initial: open", "initial: draft", "unknown states"),
        ("  approve: {from:", "  approve: {name: x, from:", "must not set 'name'"),
    ],
)
def test_rejects_bad_lifecycle(domain_copy: Path, old: str, new: str, match: str) -> None:
    replace_once(domain_copy / "lifecycle.yaml", old, new)
    with pytest.raises(DomainError, match=match):
        load_domain_from(domain_copy)


def test_a_node_ids_topology_type_comes_from_its_id_format() -> None:
    domain = load_domain()
    assert domain.topology_type_of("CELL-3-2") == domain.entity("Cell")
    assert domain.topology_type_of("SITE-3") == domain.entity("Site")
    assert domain.topology_type_of("ALM-x") is None  # not a topology node
    assert domain.topology_type_of("") is None


def test_a_root_candidates_type_is_a_nodes_or_the_transport_type_for_a_link() -> None:
    domain = load_domain()
    assert domain.element_type_of("SITE-3") == domain.entity("Site")
    assert domain.element_type_of("LNK-7") == domain.transport_type()
    assert domain.topology_type_of("LNK-7") is None  # not a node
    assert domain.element_type_of("ALM-x") is None


# --- transport links (milestone 10) -------------------------------------------------------


def test_link_is_a_transport_type_beside_the_tree() -> None:
    d = load_domain()
    link = d.transport_type()
    assert (link.name, link.parent, link.topology_level) == ("Link", None, None)
    assert link not in d.topology_types()  # the parent chain is unchanged
    assert link.make_id(n=12) == "LNK-12"
    assert {r: d.link_role(r).ends for r in d.link_roles} == {
        "main": ("Site", "AggregationNode"),
        "backup": ("Site", "AggregationNode"),
        "ring": ("AggregationNode", "AggregationNode"),
        "core_uplink": ("AggregationNode", "Core"),
    }


@pytest.mark.parametrize(
    ("role", "a", "b"),
    [
        ("main", "SITE-3", "AGG-1"),
        ("backup", "SITE-3", "AGG-2"),
        ("ring", "AGG-1", "AGG-2"),
        ("core_uplink", "AGG-2", "CORE-1"),
    ],
)
def test_check_link_accepts_the_ends_of_its_role(role: str, a: str, b: str) -> None:
    load_domain().check_link(role, a, b)


@pytest.mark.parametrize(
    ("role", "a", "b", "match"),
    [
        ("main", "CELL-3-1", "AGG-1", r"'CELL-3-1' \(Cell\) must have type Site"),
        ("ring", "AGG-1", "RTR-9", r"\(not a topology node\) must have type AggregationNode"),
        ("core_uplink", "SITE-3", "CORE-1", r"\(Site\) must have type AggregationNode"),
        ("main", "AGG-1", "SITE-3", "must have type Site"),  # ends in the role's order
        ("ring", "AGG-1", "AGG-1", "to itself"),
    ],
)
def test_check_link_rejects_bad_ends(role: str, a: str, b: str, match: str) -> None:
    with pytest.raises(ValueError, match=match):
        load_domain().check_link(role, a, b)


def test_check_link_unknown_role() -> None:
    with pytest.raises(KeyError, match="unknown link role"):
        load_domain().check_link("satellite", "SITE-3", "AGG-1")


@pytest.mark.parametrize(
    ("old", "new", "match"),
    [
        (
            "ring: {ends: [AggregationNode, AggregationNode]}",
            "ring: {ends: [Cell, Site]}",
            "'Cell' cannot be a link end",
        ),
        (
            "backup: {ends: [Site, AggregationNode]}",
            "backup: {ends: [Site, Tower]}",
            "'Tower' cannot be a link end",
        ),
        ("  - {name: connects, src: Link, dst: Core}\n", "", "no relation Link -> 'Core'"),
        ("    transport: true\n", "    transport: true\n    parent: Core\n", "no parent"),
        ("    transport: true\n", "", "expected one transport entity type, found 0"),
        (
            "ring: {ends: [AggregationNode, AggregationNode]}",
            "ring: {ends: [AggregationNode]}",
            "ends",
        ),
    ],
)
def test_rejects_bad_link_definitions(domain_copy: Path, old: str, new: str, match: str) -> None:
    replace_once(domain_copy / "entities.yaml", old, new)
    with pytest.raises(DomainError, match=match):
        load_domain_from(domain_copy)
