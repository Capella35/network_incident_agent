"""Generate the SYNTHETIC network topology from the cell subset (milestone 1, step 4).

    python -m producer.topology [--data-dir data]

One grid square = one Cell. Each row of the subset block is cut, west to east, into strips of
`sectors_per_site` squares; each strip is one Site. Sites are clustered into AggregationNodes by
seeded k-means on location, and every AggregationNode hangs off one Core. Real networks are not
built like this; the topology is labelled synthetic everywhere it is used (CLAUDE.md Rule 9).

Beside that tree, transport links (milestone 10; `link_roles` in `entities.yaml`): every site's
main uplink to its parent; a backup uplink to the next-nearest aggregation node for a seeded
share of sites; the aggregation nodes in a ring, in angular order around the core; and core
uplinks from the aggregation nodes nearest the core. The tree and every node ID are built
before the links and do not depend on them.
"""

from __future__ import annotations

import argparse
import csv
import json
import logging
import math
import random
import sys
from collections import deque
from collections.abc import Iterable, Sequence
from dataclasses import asdict, astuple, dataclass, fields
from importlib.resources import files
from pathlib import Path
from typing import Any

import yaml
from psycopg import sql
from pydantic import BaseModel, ConfigDict, Field, model_validator

from common.domain import Domain, load_domain
from producer import grid, integrity

log = logging.getLogger("producer.topology")

NODE_COLUMNS = ("node_id", "node_type", "parent_id", "lat", "lon", "square_id")
EDGE_COLUMNS = ("src", "dst", "relation")
LINK_COLUMNS = ("link_id", "role", "end_a", "end_b")


class TopologyConfig(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    version: int = Field(ge=2, le=2)
    seed: int
    sectors_per_site: int = Field(ge=1)
    aggregation_nodes: int = Field(ge=3)  # the ring needs three
    min_sites_per_aggregation_node: int = Field(ge=1)
    max_sites_per_aggregation_node: int = Field(ge=1)
    kmeans_iterations: int = Field(ge=1)
    transport_seed: int
    dual_homed_share: float = Field(ge=0, le=1)
    core_uplinks: int = Field(ge=1)

    @model_validator(mode="after")
    def _bounds(self) -> TopologyConfig:
        if self.min_sites_per_aggregation_node > self.max_sites_per_aggregation_node:
            raise ValueError("min_sites_per_aggregation_node > max_sites_per_aggregation_node")
        if self.core_uplinks > self.aggregation_nodes:
            raise ValueError("core_uplinks > aggregation_nodes")
        return self


def load_config(path: Path | None = None) -> TopologyConfig:
    text = (
        path.read_text(encoding="utf-8")
        if path is not None
        else files("producer").joinpath("topology_config.yaml").read_text(encoding="utf-8")
    )
    return TopologyConfig(**yaml.safe_load(text))


@dataclass(frozen=True)
class Node:
    node_id: str
    node_type: str
    parent_id: str | None
    lat: float
    lon: float
    square_id: int | None = None


@dataclass(frozen=True)
class Link:
    """A SYNTHETIC transport link (milestone 10): `role` from `entities.yaml` `link_roles`,
    which fixes the types of `end_a` and `end_b`, in that order."""

    link_id: str
    role: str
    end_a: str
    end_b: str


@dataclass(frozen=True)
class Topology:
    nodes: tuple[Node, ...]
    edges: tuple[tuple[str, str, str], ...]
    links: tuple[Link, ...]

    def by_type(self, node_type: str) -> list[Node]:
        return [n for n in self.nodes if n.node_type == node_type]


LINKS_FILE = "topology_links.csv"  # milestone 10


def roles() -> tuple[str, str, str, str]:
    """The link roles in `entities.yaml` order: main, backup, ring, core uplink."""
    main, backup, ring, core_uplink = load_domain().link_roles
    return main, backup, ring, core_uplink


def _mean(points: list[tuple[float, float]]) -> tuple[float, float]:
    return (sum(p[0] for p in points) / len(points), sum(p[1] for p in points) / len(points))


def _kmeans(points: list[tuple[float, float]], k: int, seed: int, iterations: int) -> list[int]:
    """Plain, deterministic k-means (k-means++ init) on planar points; returns labels."""
    if k > len(points):
        raise ValueError(f"cannot form {k} clusters from {len(points)} points")
    rng = random.Random(seed)  # noqa: S311 -- reproducible simulation, not security

    def d2(a: tuple[float, float], b: tuple[float, float]) -> float:
        return (a[0] - b[0]) ** 2 + (a[1] - b[1]) ** 2

    centres = [points[rng.randrange(len(points))]]
    while len(centres) < k:
        weights = [min(d2(p, c) for c in centres) for p in points]
        centres.append(points[rng.choices(range(len(points)), weights=weights)[0]])

    def nearest(p: tuple[float, float]) -> int:
        # ties go to the lower index, so the result never depends on float noise ordering
        return min(range(k), key=lambda j: (d2(p, centres[j]), j))

    labels = [-1] * len(points)
    for _ in range(iterations):
        new = [nearest(p) for p in points]
        if new == labels:
            break
        labels = new
        for j in range(k):
            members = [p for p, lab in zip(points, labels, strict=True) if lab == j]
            if members:
                centres[j] = _mean(members)
    return labels


def build(
    squares: dict[int, grid.Square],
    subset_ids: list[int],
    cfg: TopologyConfig,
    domain: Domain | None = None,
) -> Topology:
    """Build the topology for a rectangular block of grid squares."""
    domain = domain or load_domain()
    core_t, agg_t, site_t, cell_t = domain.topology_types()  # ordered root first

    block = [squares[i] for i in sorted(subset_ids)]
    rows = sorted({s.row for s in block}, reverse=True)  # north first
    cols = sorted({s.col for s in block})  # west first
    if len(block) != len(rows) * len(cols):
        raise ValueError("subset is not a full rectangular block of squares")
    if cols != list(range(cols[0], cols[0] + len(cols))):
        raise ValueError("subset columns are not contiguous")
    if len(cols) % cfg.sectors_per_site:
        raise ValueError(
            f"block width {len(cols)} is not a multiple of sectors_per_site {cfg.sectors_per_site}"
        )
    by_pos = {(s.row, s.col): s for s in block}

    # Sites: reading order (north-west first), strips of `sectors_per_site` squares.
    site_cells: list[list[grid.Square]] = []
    for r in rows:
        for c0 in range(0, len(cols), cfg.sectors_per_site):
            strip = cols[c0 : c0 + cfg.sectors_per_site]
            site_cells.append([by_pos[(r, c)] for c in strip])
    site_pos = [_mean([(s.lon, s.lat) for s in cells]) for cells in site_cells]

    # Aggregation nodes: k-means on an equirectangular projection (fine at city scale).
    lat0 = math.radians(sum(p[1] for p in site_pos) / len(site_pos))
    planar = [(lon * math.cos(lat0), lat) for lon, lat in site_pos]
    labels = _kmeans(planar, cfg.aggregation_nodes, cfg.seed, cfg.kmeans_iterations)
    sizes = [labels.count(j) for j in range(cfg.aggregation_nodes)]
    lo, hi = cfg.min_sites_per_aggregation_node, cfg.max_sites_per_aggregation_node
    if not all(lo <= n <= hi for n in sizes):
        raise ValueError(f"aggregation node sizes {sizes} outside [{lo}, {hi}]; change the seed")

    # Number aggregation nodes by centroid reading order, so IDs don't depend on k-means labels.
    agg_pos = {
        j: _mean([site_pos[i] for i, lab in enumerate(labels) if lab == j])
        for j in range(cfg.aggregation_nodes)
    }
    order = sorted(agg_pos, key=lambda j: (-round(agg_pos[j][1], 9), round(agg_pos[j][0], 9)))
    agg_id = {j: agg_t.make_id(n=i + 1) for i, j in enumerate(order)}

    core_lon, core_lat = _mean(site_pos)
    core_id = core_t.make_id(n=1)
    nodes: list[Node] = [Node(core_id, core_t.name, None, core_lat, core_lon)]
    for j in order:
        lon, lat = agg_pos[j]
        nodes.append(Node(agg_id[j], agg_t.name, core_id, lat, lon))
    for i, cells in enumerate(site_cells):
        site_no = i + 1
        sid = site_t.make_id(n=site_no)
        lon, lat = site_pos[i]
        nodes.append(Node(sid, site_t.name, agg_id[labels[i]], lat, lon))
        for sector, sq in enumerate(cells, start=1):
            cid = cell_t.make_id(site=site_no, sector=sector)
            nodes.append(Node(cid, cell_t.name, sid, sq.lat, sq.lon, sq.square_id))

    edges = tuple(
        (n.parent_id, n.node_id, domain.parent_relation(n.node_type).name)
        for n in nodes
        if n.parent_id is not None
    )
    links = _links(nodes, cfg, lat0)
    _check_segments(Index(nodes, links))  # and the links pass the load checks (ValueError)
    return Topology(nodes=tuple(nodes), edges=edges, links=links)


def _check_segments(index: Index) -> None:
    """ValueError if one failure would split into two incidents (`split_failures`)."""
    if split := split_failures(index):
        raise ValueError(
            f"{len(split)} failure(s) would split into two incidents (no shared uplink node "
            f"joins their sites), e.g. {sorted(split[0])}: change dual_homed_share or the seed"
        )


def _links(nodes: list[Node], cfg: TopologyConfig, lat0: float) -> tuple[Link, ...]:
    """The transport links of a built tree (module docstring), numbered main uplinks first
    (site order), then backups, the ring, and the core uplinks. Distances are planar, as for
    k-means; ties go to the lower node ID."""
    main, backup, ring, core_uplink = roles()
    core_t, agg_t, site_t, _ = load_domain().topology_types()
    (core,) = (n for n in nodes if n.node_type == core_t.name)
    aggs = [n for n in nodes if n.node_type == agg_t.name]
    sites = [n for n in nodes if n.node_type == site_t.name]

    def dist(a: Node, b: Node) -> float:
        return math.hypot((a.lon - b.lon) * math.cos(lat0), a.lat - b.lat)

    rng = random.Random(cfg.transport_seed)  # noqa: S311 -- reproducible simulation
    homed = set(rng.sample(range(len(sites)), round(cfg.dual_homed_share * len(sites))))
    ends = [(main, s.node_id, str(s.parent_id)) for s in sites]  # every site has one
    for i in sorted(homed):
        site = sites[i]
        other = min(
            (a for a in aggs if a.node_id != site.parent_id),
            key=lambda a: (dist(site, a), a.node_id),
        )
        ends.append((backup, site.node_id, other.node_id))
    around = sorted(
        aggs,
        key=lambda a: (
            math.atan2(a.lat - core.lat, (a.lon - core.lon) * math.cos(lat0)),
            a.node_id,
        ),
    )
    ends += [
        (ring, a.node_id, b.node_id) for a, b in zip(around, around[1:] + around[:1], strict=True)
    ]
    nearest = sorted(aggs, key=lambda a: (dist(core, a), a.node_id))[: cfg.core_uplinks]
    ends += [
        (core_uplink, a.node_id, core.node_id) for a in sorted(nearest, key=lambda a: a.node_id)
    ]
    link_t = load_domain().transport_type()
    return tuple(
        Link(link_t.make_id(n=i), role, a, b) for i, (role, a, b) in enumerate(ends, start=1)
    )


def _fmt(v: object) -> str:
    if v is None:
        return ""
    if isinstance(v, float):
        return f"{v:.6f}"
    return str(v)


def write(topo: Topology, out_dir: Path, meta: dict[str, Any]) -> dict[str, str]:
    """Write nodes/edges CSVs and a metadata file; returns output SHA-256s."""
    out_dir.mkdir(parents=True, exist_ok=True)
    nodes_path, edges_path = out_dir / "topology_nodes.csv", out_dir / "topology_edges.csv"
    links_path = out_dir / LINKS_FILE
    with nodes_path.open("w", newline="", encoding="utf-8") as fh:
        w = csv.writer(fh, lineterminator="\n")
        w.writerow(NODE_COLUMNS)
        for n in topo.nodes:
            row = asdict(n)
            w.writerow([_fmt(row[c]) for c in NODE_COLUMNS])
    with edges_path.open("w", newline="", encoding="utf-8") as fh:
        w = csv.writer(fh, lineterminator="\n")
        w.writerow(EDGE_COLUMNS)
        w.writerows(topo.edges)
    with links_path.open("w", newline="", encoding="utf-8") as fh:
        w = csv.writer(fh, lineterminator="\n")
        w.writerow(LINK_COLUMNS)
        w.writerows(astuple(link) for link in topo.links)
    shas = {
        "nodes_sha256": integrity.sha256_file(nodes_path),
        "edges_sha256": integrity.sha256_file(edges_path),
        "links_sha256": integrity.sha256_file(links_path),
    }
    (out_dir / "topology_meta.json").write_text(
        json.dumps({**meta, **shas}, indent=2, sort_keys=True) + "\n", encoding="utf-8"
    )
    return shas


def load_nodes(nodes_csv: Path) -> list[Node]:
    """All nodes of a written `topology_nodes.csv` (SYNTHETIC topology). The one CSV parser."""
    with nodes_csv.open(newline="", encoding="utf-8") as fh:
        return [
            Node(
                node_id=r["node_id"],
                node_type=r["node_type"],
                parent_id=r["parent_id"] or None,
                lat=float(r["lat"]),
                lon=float(r["lon"]),
                square_id=int(r["square_id"]) if r["square_id"] else None,
            )
            for r in csv.DictReader(fh)
        ]


def load_links(links_csv: Path) -> list[Link]:
    """All links of a written `topology_links.csv` (SYNTHETIC, milestone 10)."""
    with links_csv.open(newline="", encoding="utf-8") as fh:
        return [Link(**{c: r[c] for c in LINK_COLUMNS}) for r in csv.DictReader(fh)]


Route = tuple[str, ...]  # site, link, node, link, ..., core: the elements a site's traffic crosses


class Index:
    """The SYNTHETIC topology as lookups: nodes by type, cells under any node, cell maps.
    Shared by the replay, the fault injector, and (M3) the correlator. With `links`
    (milestone 10), also each site's route to the core and which sites a failure isolates or
    reroutes; the links are checked against the domain and the tree (ValueError)."""

    def __init__(self, nodes: Iterable[Node], links: Iterable[Link] = ()) -> None:
        self.nodes = {n.node_id: n for n in nodes}
        types = load_domain().topology_types()
        self.core_type, self.aggregation_type, self.cell_type, self.site_type = (
            types[0].name,
            types[1].name,
            types[-1].name,
            types[-2].name,
        )
        self._by_type: dict[str, list[str]] = {}
        self._children: dict[str, list[str]] = {}
        for n in sorted(self.nodes.values(), key=lambda n: n.node_id):
            self._by_type.setdefault(n.node_type, []).append(n.node_id)
            if n.parent_id is not None:
                self._children.setdefault(n.parent_id, []).append(n.node_id)
        self.links = {link.link_id: link for link in links}
        roles = list(load_domain().link_roles)
        self._uplinks: dict[str, list[Link]] = {}  # a site's uplinks, main first
        self._adjacent: dict[str, list[tuple[str, str]]] = {}  # between non-site nodes
        for link in self.links.values():
            self._check(link)
            if self.nodes[link.end_a].node_type == self.site_type:
                self._uplinks.setdefault(link.end_a, []).append(link)
            else:
                self._adjacent.setdefault(link.end_a, []).append((link.end_b, link.link_id))
                self._adjacent.setdefault(link.end_b, []).append((link.end_a, link.link_id))
        for ups in self._uplinks.values():
            ups.sort(key=lambda k: (roles.index(k.role), k.link_id))
        for hops in self._adjacent.values():
            hops.sort()  # fewest-hop ties go to the lower node ID, then link ID
        self.normal_routes = (
            {s: self.route(s) for s in self.of_type(self.site_type)} if self.links else {}
        )
        self._cells = frozenset(self._by_type.get(self.cell_type, ()))
        self._lost: dict[frozenset[str], tuple[str, ...]] = {}
        self._pairs: list[tuple[str, str]] | None = None

    def _check(self, link: Link) -> None:
        load_domain().check_link(link.role, link.end_a, link.end_b)
        if missing := sorted({link.end_a, link.end_b} - self.nodes.keys()):
            raise ValueError(f"{link.link_id} joins nodes not in the topology: {missing}")
        if link.role == roles()[0] and self.parent(link.end_a) != link.end_b:
            raise ValueError(f"{link.link_id}: a main uplink must join a site to its parent")

    def route(self, site_id: str, failed: frozenset[str] = frozenset()) -> Route | None:
        """A site's route to the core avoiding the `failed` node and link IDs, or None if it
        has none (isolated). The site uses its main uplink while that uplink, its aggregation
        node and some path from there are up, and its backup only otherwise (active/standby);
        from the aggregation node on, the fewest hops. Sites are never transit nodes."""
        if not self.links:
            raise ValueError("this topology has no transport links")
        if unknown := sorted(failed - self.nodes.keys() - self.links.keys()):
            raise ValueError(f"unknown failed elements: {unknown}")
        if site_id in failed:
            return None
        for up in self._uplinks.get(site_id, ()):
            if up.link_id not in failed and (rest := self._to_core(up.end_b, failed)):
                return (site_id, up.link_id, *rest)
        return None

    def _to_core(self, start: str, failed: frozenset[str]) -> Route | None:
        """The fewest-hop path from a non-site node to the core (breadth-first), or None."""
        if start in failed:
            return None
        back: dict[str, tuple[str, str]] = {start: (start, "")}
        queue = deque([start])
        while queue:
            node = queue.popleft()
            if self.nodes[node].node_type == self.core_type:
                path = [node]
                while path[-1] != start:
                    prev, link_id = back[path[-1]]
                    path += [link_id, prev]
                return tuple(reversed(path))
            for other, link_id in self._adjacent.get(node, ()):
                if link_id not in failed and other not in failed and other not in back:
                    back[other] = (node, link_id)
                    queue.append(other)
        return None

    def isolated_by(self, failed: frozenset[str]) -> tuple[str, ...]:
        """The sites with no route to the core once `failed` is down, sorted."""
        return tuple(s for s in self.normal_routes if self.route(s, failed) is None)

    def rerouted_by(self, failed: frozenset[str]) -> tuple[str, ...]:
        """The sites that still reach the core once `failed` is down, but on another route
        than their normal one, sorted."""
        return tuple(
            s
            for s, normal in self.normal_routes.items()
            if self.route(s, failed) not in (None, normal)
        )

    def of_type(self, node_type: str) -> list[str]:
        """Node IDs of one type, sorted."""
        return self._by_type.get(node_type, [])

    def parent(self, node_id: str) -> str | None:
        """The node's parent ID (None at the top of the tree)."""
        return self.nodes[node_id].parent_id

    def ancestors(self, node_id: str) -> tuple[str, ...]:
        """The node and every node above it, up to the top of the tree."""
        chain = [node_id]
        while (parent := self.parent(chain[-1])) is not None:
            chain.append(parent)
        return tuple(chain)

    def common_ancestors(self, nodes: Iterable[str]) -> tuple[str, ...]:
        """The nodes' lowest common ancestor and every node above it, deepest first."""
        first, *rest = (self.ancestors(n) for n in nodes)
        return tuple(n for n in first if all(n in chain for chain in rest))

    def aggregation_node(self, site_id: str) -> str:
        """The aggregation node a site hangs off (the grouping key of an incident). Raises
        `ValueError` if `site_id` is not a site of this topology."""
        node = self.nodes.get(site_id)
        if node is None or node.node_type != self.site_type or node.parent_id is None:
            raise ValueError(f"{site_id} is not a site in the topology (rebuilt?)")
        return node.parent_id

    def uplinks(self, site_id: str) -> tuple[Link, ...]:
        """A site's uplinks, its main one first; none without links or for another node."""
        return tuple(self._uplinks.get(site_id, ()))

    def uplink_nodes(self, site_id: str) -> tuple[str, ...]:
        """The aggregation nodes a site's uplinks reach, its own first (milestone 10: a site's
        place in the transport segment). Without links, its aggregation node only."""
        own = self.aggregation_node(site_id)
        far = sorted({k.end_b for k in self._uplinks.get(site_id, ())} - {own})
        return (own, *far)

    def cells_under(self, node_id: str) -> tuple[str, ...]:
        """The cells at or below a node, sorted."""
        if self.nodes[node_id].node_type == self.cell_type:
            return (node_id,)
        return tuple(
            sorted(c for k in self._children.get(node_id, ()) for c in self.cells_under(k))
        )

    def lost_cells(self, failed: frozenset[str]) -> tuple[str, ...]:
        """The cells that lose service while `failed` (nodes and links) is down, sorted: those of
        the sites left without a route to the core, and a failed cell itself. Without links
        (the tree), the cells under the failed nodes. Cached: the correlator asks for every
        candidate of every incident."""
        if (lost := self._lost.get(failed)) is None:
            if self.links:
                cells = {c for s in self.isolated_by(failed) for c in self.cells_under(s)}
                cells |= {n for n in failed if n in self._cells}
            else:
                cells = {c for n in failed for c in self.cells_under(n)}
            lost = self._lost[failed] = tuple(sorted(cells))
        return lost

    def compound_pairs(self) -> list[tuple[str, str]]:
        """Link pairs that together cut off a site neither cuts off alone (a compound fault's
        candidates: e.g. a dual-homed site's two uplinks, two ring links, the core-uplink pair),
        sorted. Computed once."""
        if self._pairs is None:
            links = sorted(self.links)
            alone = {k: set(self.isolated_by(frozenset({k}))) for k in links}
            self._pairs = [
                (a, b)
                for i, a in enumerate(links)
                for b in links[i + 1 :]
                if set(self.isolated_by(frozenset({a, b}))) - alone[a] - alone[b]
            ]
        return self._pairs

    def failures(self) -> list[tuple[tuple[str, ...], str]]:
        """What one fault can fail, with its level: each node (by ID), each link, each
        `compound_pairs` pair (both at the transport level), in that order."""
        link = load_domain().transport_type().name
        return [
            *(((n,), self.nodes[n].node_type) for n in sorted(self.nodes)),
            *(((k,), link) for k in sorted(self.links)),
            *((pair, link) for pair in self.compound_pairs()),
        ]

    def cells_by_square(self) -> dict[int, str]:
        """Milan square_id -> Cell node_id."""
        return {
            n.square_id: n.node_id
            for n in self.nodes.values()
            if n.node_type == self.cell_type and n.square_id is not None
        }

    def cell_sites(self) -> dict[str, str]:
        """Cell node_id -> parent Site node_id."""
        return {
            n.node_id: n.parent_id
            for n in self.nodes.values()
            if n.node_type == self.cell_type and n.parent_id is not None
        }


def split_failures(index: Index) -> list[frozenset[str]]:
    """Failures (one aggregation node, one link, or a `compound_pairs` pair: what one fault
    can fail) whose isolated and rerouted sites are not all joined through the aggregation nodes
    their uplinks reach. The correlator groups alarms by exactly that (`correlation.group`,
    milestone 10), so it would split such a failure into two incidents; `make topology` refuses
    a topology with one."""
    link = load_domain().transport_type().name
    failures = [
        frozenset(f) for f, level in index.failures() if level in (index.aggregation_type, link)
    ]
    return [
        f for f in failures if _parts(index, {*index.isolated_by(f), *index.rerouted_by(f)}) > 1
    ]


def _parts(index: Index, sites: set[str]) -> int:
    """How many groups `sites` form when sites reaching a common aggregation node join."""
    root: dict[str, str] = {}

    def find(n: str) -> str:
        while root.setdefault(n, n) != n:
            n = root[n]
        return n

    for s in sites:
        own, *far = index.uplink_nodes(s)
        for n in far:
            root[find(n)] = find(own)
    return len({find(index.uplink_nodes(s)[0]) for s in sites})


def load_index(processed: Path) -> Index:
    """The written topology with its transport links (milestone 10)."""
    nodes_csv, links_csv = processed / "topology_nodes.csv", processed / LINKS_FILE
    if not nodes_csv.exists():
        raise FileNotFoundError(f"{nodes_csv} missing: run `make data` first")
    if not links_csv.exists():
        raise FileNotFoundError(f"{links_csv} missing: run `make topology` (milestone 10)")
    return Index(load_nodes(nodes_csv), load_links(links_csv))


def _select(reader: Any, table: str, columns: Sequence[str]) -> list[dict[str, Any]]:
    query = sql.SQL("SELECT {} FROM {}").format(
        sql.SQL(", ").join(map(sql.Identifier, columns)), sql.Identifier(table)
    )
    return [dict(zip(columns, r, strict=True)) for r in reader.execute(query).fetchall()]


def index_from_db(reader: Any) -> Index:
    """The SYNTHETIC topology from Postgres `topology_nodes` and `topology_links`
    (`make db-topology`), through `reader` (a connection). Refuses (RuntimeError) an empty table
    of either: without links the correlator would group and rank on the tree and drift from the
    offline correlator, and the console and agent would show no transport paths."""
    nodes = _select(reader, "topology_nodes", [f.name for f in fields(Node)])
    links = _select(reader, "topology_links", LINK_COLUMNS)
    for table, rows in (("topology_nodes", nodes), ("topology_links", links)):
        if not rows:
            raise RuntimeError(f"{table} is empty: run `make db-topology`")
    return Index((Node(**r) for r in nodes), (Link(**r) for r in links))


def load_cells(nodes_csv: Path) -> dict[int, str]:
    """Map Milan square_id -> Cell node_id from a written `topology_nodes.csv`."""
    return Index(load_nodes(nodes_csv)).cells_by_square()


def load_cell_sites(nodes_csv: Path) -> dict[str, str]:
    """Map Cell node_id -> parent Site node_id from a written `topology_nodes.csv`."""
    return Index(load_nodes(nodes_csv)).cell_sites()


def run(data_dir: Path, config_path: Path | None = None) -> Topology:
    grid_path = data_dir / "raw" / "milano-grid.geojson"
    subset_path = data_dir / "processed" / "subset.json"
    for p in (grid_path, subset_path):
        if not p.exists():
            raise FileNotFoundError(f"{p} missing: run `make data` first")
    cfg = load_config(config_path)
    subset = json.loads(subset_path.read_text(encoding="utf-8"))
    topo = build(grid.load_squares(grid_path), subset["square_ids"], cfg)
    counts = {t: len(topo.by_type(t)) for t in (e.name for e in load_domain().topology_types())}
    link_counts = {r: sum(k.role == r for k in topo.links) for r in load_domain().link_roles}
    meta = {
        "synthetic": True,
        "description": (
            "SYNTHETIC topology: Milan grid squares mapped to cells, sites, aggregation nodes, "
            "and one core by proximity. Not a real network."
        ),
        "generator": "producer.topology",
        "config": cfg.model_dump(),
        "grid_sha256": integrity.sha256_file(grid_path),
        "subset_sha256": integrity.sha256_file(subset_path),
        "counts": counts,
        "link_counts": link_counts,
    }
    write(topo, data_dir / "processed", meta)
    log.info(
        "topology (synthetic): %s; links: %s",
        ", ".join(f"{v} {k}" for k, v in counts.items()),
        ", ".join(f"{v} {k}" for k, v in link_counts.items()),
    )
    return topo


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawTextHelpFormatter)
    ap.add_argument("--data-dir", type=Path, default=Path("data"))
    ap.add_argument("--config", type=Path, default=None, help="override topology_config.yaml")
    args = ap.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
    try:
        run(args.data_dir, args.config)
    except (FileNotFoundError, ValueError) as exc:
        log.error("%s", exc)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
