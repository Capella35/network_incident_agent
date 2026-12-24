"""Small synthetic fixtures shaped like the Milan files (never real Milan data)."""

from __future__ import annotations

import json
from collections import defaultdict
from collections.abc import Callable
from datetime import UTC, datetime
from pathlib import Path

import pytest

from producer import integrity, topology, transport_load

# 2013-11-05 is a Milan local day starting 2013-11-04 23:00 UTC (CET, UTC+1).
DAY = "2013-11-05"
DAY_START_MS = int(datetime(2013, 11, 4, 23, 0, tzinfo=UTC).timestamp() * 1000)
STEP_MS = 600_000


def write_grid(path: Path, side: int = 100) -> None:
    """A side x side grid with Milan-like coordinates; id = row * side + col + 1."""
    feats = []
    for row in range(side):
        for col in range(side):
            lon0, lat0 = 9.0115 + col * 0.003, 45.3577 + row * 0.00211
            ring = [
                [lon0, lat0],
                [lon0 + 0.003, lat0],
                [lon0 + 0.003, lat0 + 0.00211],
                [lon0, lat0 + 0.00211],
                [lon0, lat0],
            ]
            feats.append(
                {
                    "type": "Feature",
                    "properties": {"cellId": row * side + col + 1},
                    "geometry": {"type": "Polygon", "coordinates": [ring]},
                }
            )
    path.write_text(json.dumps({"type": "FeatureCollection", "features": feats}))


def tsv_row(square: int, t_ms: int, cc: int, *vals: float | None) -> str:
    cells = ["" if v is None else repr(v) for v in vals]
    cells += [""] * (5 - len(cells))
    return "\t".join([str(square), str(t_ms), str(cc), *cells])


@pytest.fixture
def make_published() -> Callable[..., dict[str, integrity.PublishedFile]]:
    def _make(*paths: Path) -> dict[str, integrity.PublishedFile]:
        out = {}
        for p in paths:
            h = integrity.hash_file(p)
            out[p.name] = integrity.PublishedFile(p.name, "10.0/TEST", 1, h.md5, h.size_bytes)
        return out

    return _make


def node(node_id: str, node_type: str, parent: str | None, sq: int | None = None) -> topology.Node:
    return topology.Node(node_id, node_type, parent, 45.46, 9.19, sq)


# Transport links of `small_index` (milestone 10): main uplinks LNK-1..3, SITE-2's backup to
# AGG-2 (LNK-4), the AGG-1 -- AGG-2 ring link (LNK-5), and both nodes' core uplinks (LNK-6, 7).
SMALL_LINKS = (
    topology.Link("LNK-1", "main", "SITE-1", "AGG-1"),
    topology.Link("LNK-2", "main", "SITE-2", "AGG-1"),
    topology.Link("LNK-3", "main", "SITE-3", "AGG-2"),
    topology.Link("LNK-4", "backup", "SITE-2", "AGG-2"),
    topology.Link("LNK-5", "ring", "AGG-1", "AGG-2"),
    topology.Link("LNK-6", "core_uplink", "AGG-1", "CORE-1"),
    topology.Link("LNK-7", "core_uplink", "AGG-2", "CORE-1"),
)


def small_index(squares: bool = True) -> topology.Index:
    """CORE-1 > AGG-1 > SITE-1, SITE-2; AGG-2 > SITE-3; 3 cells per site (squares 1..9, or
    none), with `SMALL_LINKS`."""
    nodes = [node("CORE-1", "Core", None)]
    nodes += [node(a, "AggregationNode", "CORE-1") for a in ("AGG-1", "AGG-2")]
    for s, agg in ((1, "AGG-1"), (2, "AGG-1"), (3, "AGG-2")):
        nodes.append(node(f"SITE-{s}", "Site", agg))
        nodes += [
            node(f"CELL-{s}-{k}", "Cell", f"SITE-{s}", 3 * (s - 1) + k if squares else None)
            for k in (1, 2, 3)
        ]
    return topology.Index(nodes, SMALL_LINKS)


@pytest.fixture
def index() -> topology.Index:
    return small_index()


def flat_loads(capacity: float = 1e9, **tight: float) -> transport_load.Loads:
    """`small_index`'s three sites at load 10 in every interval; every element at `capacity`
    except the ones named in `tight` (e.g. `**{"LNK-7": 12.5}`)."""
    elements = [k.link_id for k in SMALL_LINKS] + ["AGG-1", "AGG-2"]
    return transport_load.Loads(
        by_interval=defaultdict(lambda: {"SITE-1": 10.0, "SITE-2": 10.0, "SITE-3": 10.0}),
        capacity={e: tight.get(e, capacity) for e in elements},
        onset=0.8,
        max_utilisation=0.98,
    )
