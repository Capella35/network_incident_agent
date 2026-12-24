from __future__ import annotations

import csv
import json
from pathlib import Path

import pytest

from common.domain import load_domain
from producer import grid, topology
from tests.factories import INDEX
from tests.producer.conftest import write_grid


@pytest.fixture(scope="module")
def squares(tmp_path_factory: pytest.TempPathFactory) -> dict[int, grid.Square]:
    path = tmp_path_factory.mktemp("grid") / "milano-grid.geojson"
    write_grid(path)
    return grid.load_squares(path)


@pytest.fixture(scope="module")
def subset(squares: dict[int, grid.Square]) -> list[int]:
    centre = grid.nearest_square(squares, *grid.DUOMO_LON_LAT)
    return grid.select_block(squares, centre, grid.SUBSET_BLOCK)


@pytest.fixture(scope="module")
def topo(squares: dict[int, grid.Square], subset: list[int]) -> topology.Topology:
    return topology.build(squares, subset, topology.load_config())


def test_counts(topo: topology.Topology) -> None:
    assert len(topo.by_type("Core")) == 1
    assert len(topo.by_type("AggregationNode")) == 5
    assert len(topo.by_type("Site")) == 48
    assert len(topo.by_type("Cell")) == 144
    assert len(topo.edges) == 5 + 48 + 144


def test_ids_match_domain_patterns(topo: topology.Topology) -> None:
    d = load_domain()
    ids = [n.node_id for n in topo.nodes]
    assert len(ids) == len(set(ids))
    for n in topo.nodes:
        assert d.entity(n.node_type).matches(n.node_id), n.node_id


def test_every_cell_reaches_core_through_each_level(topo: topology.Topology) -> None:
    by_id = {n.node_id: n for n in topo.nodes}
    for cell in topo.by_type("Cell"):
        chain = [cell.node_type]
        node = cell
        while node.parent_id is not None:
            node = by_id[node.parent_id]
            chain.append(node.node_type)
        assert chain == ["Cell", "Site", "AggregationNode", "Core"]


def test_each_square_is_one_cell(topo: topology.Topology, subset: list[int]) -> None:
    assert sorted(n.square_id for n in topo.by_type("Cell") if n.square_id) == sorted(subset)
    assert all(n.square_id is None for n in topo.nodes if n.node_type != "Cell")


def test_sites_are_adjacent_strips(
    topo: topology.Topology, squares: dict[int, grid.Square]
) -> None:
    cells_by_site: dict[str, list[grid.Square]] = {}
    for c in topo.by_type("Cell"):
        assert c.parent_id is not None and c.square_id is not None
        cells_by_site.setdefault(c.parent_id, []).append(squares[c.square_id])
    for cells in cells_by_site.values():
        assert len(cells) == 3
        assert len({s.row for s in cells}) == 1
        cols = sorted(s.col for s in cells)
        assert cols == list(range(cols[0], cols[0] + 3))


def test_aggregation_node_sizes(topo: topology.Topology) -> None:
    cfg = topology.load_config()
    for agg in topo.by_type("AggregationNode"):
        n = sum(1 for s in topo.by_type("Site") if s.parent_id == agg.node_id)
        assert cfg.min_sites_per_aggregation_node <= n <= cfg.max_sites_per_aggregation_node


def test_edges_use_domain_relation(topo: topology.Topology) -> None:
    assert {rel for _, _, rel in topo.edges} == {"parent_of"}
    parent = {n.node_id: n.parent_id for n in topo.nodes}
    assert all(parent[dst] == src for src, dst, _ in topo.edges)


def test_deterministic(squares: dict[int, grid.Square], subset: list[int]) -> None:
    cfg = topology.load_config()
    assert topology.build(squares, subset, cfg) == topology.build(squares, subset, cfg)


def test_rejects_bad_block(squares: dict[int, grid.Square], subset: list[int]) -> None:
    cfg = topology.load_config()
    with pytest.raises(ValueError, match="rectangular"):
        topology.build(squares, subset[:-1], cfg)
    narrow = cfg.model_copy(update={"sectors_per_site": 5})
    with pytest.raises(ValueError, match="multiple"):
        topology.build(squares, subset, narrow)


def test_rejects_unbalanced_aggregation(squares: dict[int, grid.Square], subset: list[int]) -> None:
    cfg = topology.load_config().model_copy(update={"min_sites_per_aggregation_node": 20})
    with pytest.raises(ValueError, match="outside"):
        topology.build(squares, subset, cfg)


def test_config_validation(tmp_path: Path) -> None:
    p = tmp_path / "c.yaml"
    p.write_text(
        "version: 2\nseed: 1\nsectors_per_site: 3\naggregation_nodes: 5\n"
        "min_sites_per_aggregation_node: 9\nmax_sites_per_aggregation_node: 3\n"
        "kmeans_iterations: 10\ntransport_seed: 1\ndual_homed_share: 0.5\ncore_uplinks: 2\n"
    )
    with pytest.raises(ValueError, match="min_sites"):
        topology.load_config(p)
    with pytest.raises(ValueError, match="core_uplinks"):
        topology.TopologyConfig(**{**topology.load_config().model_dump(), "core_uplinks": 6})


def test_run_writes_files_and_is_reproducible(tmp_path: Path) -> None:
    raw, processed = tmp_path / "raw", tmp_path / "processed"
    raw.mkdir()
    processed.mkdir()
    write_grid(raw / "milano-grid.geojson")
    sub = grid.build_subset(raw / "milano-grid.geojson")
    (processed / "subset.json").write_text(json.dumps(sub))

    assert topology.main(["--data-dir", str(tmp_path)]) == 0
    meta = json.loads((processed / "topology_meta.json").read_text())
    assert meta["synthetic"] is True
    assert meta["counts"] == {"Core": 1, "AggregationNode": 5, "Site": 48, "Cell": 144}
    assert meta["link_counts"] == {"main": 48, "backup": 24, "ring": 5, "core_uplink": 2}
    assert topology.load_links(processed / "topology_links.csv") == list(
        topology.build(
            grid.load_squares(raw / "milano-grid.geojson"),
            sub["square_ids"],
            topology.load_config(),
        ).links
    )

    with (processed / "topology_nodes.csv").open() as fh:
        rows = list(csv.DictReader(fh))
    assert list(rows[0]) == list(topology.NODE_COLUMNS)
    assert rows[0]["node_id"] == "CORE-1" and rows[0]["parent_id"] == ""

    first = (processed / "topology_nodes.csv").read_bytes()
    topology.main(["--data-dir", str(tmp_path)])
    assert (processed / "topology_nodes.csv").read_bytes() == first


def test_run_needs_subset(tmp_path: Path) -> None:
    assert topology.main(["--data-dir", str(tmp_path)]) == 1


def test_aggregation_node_of_a_site_and_refusal_of_other_nodes() -> None:
    assert [INDEX.aggregation_node(s) for s in ("SITE-1", "SITE-2", "SITE-3")] == [
        "AGG-1",
        "AGG-1",
        "AGG-2",
    ]
    for not_a_site in ("CELL-1-1", "AGG-1", "SITE-9"):
        with pytest.raises(ValueError, match="not a site"):
            INDEX.aggregation_node(not_a_site)


def test_ancestors_run_from_the_node_to_the_top() -> None:
    assert INDEX.ancestors("CELL-1-2") == ("CELL-1-2", "SITE-1", "AGG-1", "CORE-1")
    assert INDEX.ancestors("CORE-1") == ("CORE-1",)


def test_common_ancestors_start_at_the_lowest() -> None:
    assert INDEX.common_ancestors(["CELL-1-1", "CELL-2-1"]) == ("AGG-1", "CORE-1")
    assert INDEX.common_ancestors(["CELL-1-1"]) == ("CELL-1-1", "SITE-1", "AGG-1", "CORE-1")


# --- transport links (milestone 10) -------------------------------------------------------


def test_links_per_role(topo: topology.Topology) -> None:
    by_role: dict[str, list[topology.Link]] = {}
    for link in topo.links:
        by_role.setdefault(link.role, []).append(link)
    assert {r: len(v) for r, v in by_role.items()} == {
        "main": 48,
        "backup": 24,
        "ring": 5,
        "core_uplink": 2,
    }
    assert [k.link_id for k in topo.links] == [f"LNK-{i}" for i in range(1, 80)]
    parent = {n.node_id: n.parent_id for n in topo.nodes}
    assert all(parent[k.end_a] == k.end_b for k in by_role["main"])
    assert all(parent[k.end_a] != k.end_b for k in by_role["backup"])
    ring = {k.end_a: k.end_b for k in by_role["ring"]}  # one cycle through all five
    node, seen = "AGG-1", []
    while node not in seen:
        seen.append(node)
        node = ring[node]
    assert sorted(seen) == sorted(n.node_id for n in topo.by_type("AggregationNode"))
    assert len({k.end_a for k in by_role["core_uplink"]}) == 2


def test_links_never_change_the_tree(squares: dict[int, grid.Square], subset: list[int]) -> None:
    cfg = topology.load_config()
    other = cfg.model_copy(update={"transport_seed": 7, "dual_homed_share": 1.0, "core_uplinks": 4})
    a, b = topology.build(squares, subset, cfg), topology.build(squares, subset, other)
    assert (a.nodes, a.edges) == (b.nodes, b.edges)
    assert a.links != b.links


def test_every_generated_site_reaches_the_core(topo: topology.Topology) -> None:
    index = topology.Index(topo.nodes, topo.links)
    assert index.isolated_by(frozenset()) == ()
    for site in index.of_type("Site"):
        route = index.route(site)
        assert route is not None and route[2] == index.parent(site)  # the main uplink first


def _link(n: int, role: str, a: str, b: str) -> topology.Link:
    return topology.Link(f"LNK-{n}", role, a, b)


# A small meshed SYNTHETIC topology: the factories' INDEX nodes plus AGG-3 (SITE-4), AGG-1..3
# in a ring, AGG-1 and AGG-2 uplinked to CORE-1. SITE-2 is dual-homed (backup to AGG-2).
MESH = topology.Index(
    [
        *INDEX.nodes.values(),
        topology.Node("AGG-3", "AggregationNode", "CORE-1", 45.46, 9.19),
        topology.Node("SITE-4", "Site", "AGG-3", 45.46, 9.19),
    ],
    [
        _link(1, "main", "SITE-1", "AGG-1"),
        _link(2, "main", "SITE-2", "AGG-1"),
        _link(3, "main", "SITE-3", "AGG-2"),
        _link(4, "main", "SITE-4", "AGG-3"),
        _link(5, "backup", "SITE-2", "AGG-2"),
        _link(6, "ring", "AGG-1", "AGG-2"),
        _link(7, "ring", "AGG-2", "AGG-3"),
        _link(8, "ring", "AGG-3", "AGG-1"),
        _link(9, "core_uplink", "AGG-1", "CORE-1"),
        _link(10, "core_uplink", "AGG-2", "CORE-1"),
    ],
)


def test_route_takes_the_main_uplink_then_the_fewest_hops_ties_to_the_lower_id() -> None:
    assert MESH.route("SITE-1") == ("SITE-1", "LNK-1", "AGG-1", "LNK-9", "CORE-1")
    # AGG-3 is one ring hop from both uplinked nodes: AGG-1 wins the tie
    assert MESH.route("SITE-4") == ("SITE-4", "LNK-4", "AGG-3", "LNK-8", "AGG-1", "LNK-9", "CORE-1")


def test_the_backup_uplink_is_standby() -> None:
    # SITE-2's backup reaches an uplinked node in as few hops, but the main uplink is used
    assert MESH.route("SITE-2") == ("SITE-2", "LNK-2", "AGG-1", "LNK-9", "CORE-1")
    # main uplink up, but AGG-1 cut off from the core: the backup takes over
    cut_off = frozenset({"LNK-9", "LNK-6", "LNK-8"})
    assert MESH.route("SITE-2", cut_off) == ("SITE-2", "LNK-5", "AGG-2", "LNK-10", "CORE-1")
    assert MESH.isolated_by(cut_off) == ("SITE-1",)


def test_cutting_a_dual_homed_sites_main_link_reroutes_it() -> None:
    cut = frozenset({"LNK-2"})
    assert MESH.isolated_by(cut) == ()
    assert MESH.rerouted_by(cut) == ("SITE-2",)
    assert MESH.route("SITE-2", cut) == ("SITE-2", "LNK-5", "AGG-2", "LNK-10", "CORE-1")


def test_cutting_both_of_its_links_isolates_it() -> None:
    assert MESH.isolated_by(frozenset({"LNK-2", "LNK-5"})) == ("SITE-2",)


def test_an_aggregation_node_failure_isolates_exactly_its_single_homed_sites() -> None:
    down = frozenset({"AGG-1"})
    assert MESH.isolated_by(down) == ("SITE-1",)  # SITE-2 has a backup
    assert MESH.rerouted_by(down) == ("SITE-2", "SITE-4")  # SITE-4 around the ring
    assert MESH.route("SITE-4", down) == (
        "SITE-4",
        "LNK-4",
        "AGG-3",
        "LNK-7",
        "AGG-2",
        "LNK-10",
        "CORE-1",
    )


def test_the_core_uplink_pair_and_the_core_are_single_points_of_failure() -> None:
    every = ("SITE-1", "SITE-2", "SITE-3", "SITE-4")
    assert MESH.isolated_by(frozenset({"LNK-9"})) == ()  # one uplink: rerouted around
    assert MESH.isolated_by(frozenset({"LNK-9", "LNK-10"})) == every
    assert MESH.isolated_by(frozenset({"CORE-1"})) == every


def test_a_site_is_never_a_transit_node() -> None:
    # With AGG-2's uplink and ring links down, SITE-3 is cut off even though SITE-2 joins
    # AGG-2 to AGG-1: traffic does not cross a site.
    assert "SITE-3" in MESH.isolated_by(frozenset({"LNK-10", "LNK-6", "LNK-7"}))


def test_route_refuses_unknown_elements_and_a_tree_without_links() -> None:
    with pytest.raises(ValueError, match="unknown failed elements"):
        MESH.route("SITE-1", frozenset({"LNK-99"}))
    with pytest.raises(ValueError, match="no transport links"):
        INDEX.route("SITE-1")
    assert MESH.route("SITE-1", frozenset({"SITE-1"})) is None  # a failed site reaches nothing


@pytest.mark.parametrize(
    ("bad", "match"),
    [
        (_link(11, "ring", "AGG-1", "AGG-7"), "not in the topology"),
        (_link(11, "main", "SITE-3", "AGG-1"), "to its parent"),
        (_link(11, "backup", "CELL-1-1", "AGG-2"), "must have type Site"),
    ],
)
def test_index_rejects_a_bad_link(bad: topology.Link, match: str) -> None:
    with pytest.raises(ValueError, match=match):
        topology.Index(MESH.nodes.values(), [*MESH.links.values(), bad])


def test_uplink_nodes() -> None:
    assert MESH.uplink_nodes("SITE-2") == ("AGG-1", "AGG-2")  # own first, then the backup's
    assert MESH.uplink_nodes("SITE-1") == ("AGG-1",)
    assert INDEX.uplink_nodes("SITE-2") == ("AGG-1",)  # no links: the tree's aggregation node


def test_a_failure_whose_sites_share_no_uplink_node_is_a_split_failure() -> None:
    # SITE-4 (AGG-3, no backup) reaches the core through AGG-1, and nothing joins AGG-3 to
    # AGG-1 or AGG-2: AGG-1 down or its core uplink cut reroutes SITE-4 apart from AGG-1's
    # sites, and both core uplinks cut isolate it apart from them; the correlator would open
    # two incidents for each
    assert topology.split_failures(MESH) == [
        frozenset({"AGG-1"}),
        frozenset({"LNK-9"}),
        frozenset({"LNK-9", "LNK-10"}),
    ]


def test_the_generated_topology_has_no_split_failure(topo: topology.Topology) -> None:
    assert topology.split_failures(topology.Index(topo.nodes, topo.links)) == []


def test_build_refuses_a_topology_with_a_split_failure(
    squares: dict[int, grid.Square], subset: list[int], monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(topology, "split_failures", lambda _i: [frozenset({"LNK-1", "LNK-2"})])
    with pytest.raises(ValueError, match=r"1 failure\(s\) would split.*LNK-1"):
        topology.build(squares, subset, topology.load_config())
