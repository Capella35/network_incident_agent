"""MODELED transport load and congestion (milestone 10 step 3b).

    python -m producer.transport_load [--data-dir data]     # or: make calibrate-transport

The Milan data has no transport layer, so everything here is MODELED (Rule 9), like the cell
KPIs of `kpi_model`, and belongs to the fault injector only: the correlator, classifier and agent
never see the capacities (Rule 15; tests/test_import_boundaries.py).

- An **element** is a link or an aggregation node on a site's route to the core
  (`topology.Index.route`); the core is not capacity-limited.
- An element's **load** in an interval is the sum of the load KPI (`kpi_model.yaml`
  `load_kpi`) of the sites routed through it.
- Its **capacity** follows the cell-capacity rule (`kpi_model.yaml` `capacity`): its no-fault
  training-week load at the quantile x headroom, at least `min_fraction_of_median` of the
  median (training days only, Rule 7; intervals with a data gap left out). A backup uplink
  carries nothing normally, so it is sized like its site's main uplink; a ring link that stands
  by (load below the floor) like the ring links that carry traffic (their median).
- Under a failure, a site gets the **congestion** of the worst element on its route, relative to
  the no-fault state (no transport congestion is in the cell KPIs, so a no-fault interval never
  changes): latency x q(rho_fault) / q(rho_normal), with q(rho) = 1 up to `congestion_onset`, else
  (1 - onset) / (1 - min(rho, max_utilisation)) (the `kpi_model` queueing form and cap); traffic
  x min(1, 1/rho_fault) / min(1, 1/rho_normal) (the excess is lost). A fault never makes a site
  faster or carry more.
"""

from __future__ import annotations

import argparse
import json
import logging
import statistics
import sys
from collections import defaultdict
from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from datetime import date, datetime
from pathlib import Path
from typing import Any

import polars as pl

from common import splits, telemetry
from producer import data_prep, integrity, kpi_model, topology

log = logging.getLogger("producer.transport_load")

CALIBRATION_FILE = "transport_calibration.json"

SiteLoads = Mapping[str, float]  # site -> load in one interval


@dataclass(frozen=True)
class Loads:
    """What congestion is computed from: each site's load per interval (real traffic) for the
    days a schedule covers, and each element's MODELED capacity; and per cell, its no-fault load
    per interval as a share of its own MODELED capacity."""

    by_interval: Mapping[datetime, SiteLoads]
    capacity: Mapping[str, float]
    onset: float  # utilisation above which an element slows its traffic
    max_utilisation: float
    cells: pl.DataFrame  # `interval_start`, then one column per cell


def _cell_utilisation(
    frame: pl.DataFrame, index: topology.Index, load_kpi: str, capacity: Mapping[str, float]
) -> pl.DataFrame:
    """`Loads.cells` from processed traffic (0 in a data gap, which carries no traffic). A table,
    not a mapping per interval: labeling the training weeks has little memory to spare (R1)."""
    cell = pl.col("square_id").replace_strict(index.cells_by_square(), return_dtype=pl.String)
    return (
        telemetry.add_real_kpis(frame)
        .select("interval_start", cell.alias("cell_id"), pl.col(load_kpi).alias("load"))
        .with_columns(
            pl.col("load") / pl.col("cell_id").replace_strict(capacity, return_dtype=pl.Float64)
        )
        .pivot(on="cell_id", index="interval_start", values="load")
        .sort("interval_start")
    )


def site_loads(frame: pl.DataFrame, index: topology.Index, load_kpi: str) -> pl.DataFrame:
    """Per (site_id, interval_start): the sites' summed load KPI and whether any of their cells
    had a data gap then."""
    site_of = index.cell_sites()
    sites = {sq: site_of[cell] for sq, cell in index.cells_by_square().items()}
    return (
        telemetry.add_real_kpis(frame)
        .with_columns(
            pl.col("square_id").replace_strict(sites, return_dtype=pl.String).alias("site_id")
        )
        .group_by("site_id", "interval_start")
        .agg(pl.col(load_kpi).sum().alias("load"), pl.col("data_gap").any().alias("gap"))
    )


def _by_interval(frame: pl.DataFrame) -> dict[datetime, dict[str, float]]:
    out: dict[datetime, dict[str, float]] = defaultdict(dict)
    for site, at, load in frame.select("site_id", "interval_start", "load").iter_rows():
        out[at][site] = load
    return dict(out)


def element_loads(
    routes: Mapping[str, topology.Route | None], loads: SiteLoads
) -> dict[str, float]:
    """Each element's load: the sum over the sites routed through it (route[1:-1]: the links
    and aggregation nodes between a site and the core)."""
    out: dict[str, float] = defaultdict(float)
    for site, route in routes.items():
        for element in (route or ())[1:-1]:
            out[element] += loads.get(site, 0.0)
    return dict(out)


def calibrate(
    days: Iterable[date], frame: pl.DataFrame, index: topology.Index, params: kpi_model.Params
) -> dict[str, Any]:
    """Each element's capacity from the training `days`' traffic `frame` (Rule 7)."""
    days = sorted(days)
    if not days:
        raise ValueError("no training days to calibrate on")
    for d in days:
        splits.require(d, splits.Split.TRAIN)
    loads = site_loads(frame, index, params.load_kpi)
    gapped = set(loads.filter(pl.col("gap"))["interval_start"].to_list())
    series: dict[str, list[float]] = defaultdict(list)
    for at, by_site in sorted(_by_interval(loads).items()):
        if at not in gapped:
            for element, load in element_loads(index.normal_routes, by_site).items():
                series[element].append(load)
    cap = params.capacity
    q = {e: _quantile(v, cap.quantile) for e, v in series.items()}
    main, backup, ring, _ = topology.roles()
    main_of = {k.end_a: k.link_id for k in index.links.values() if k.role == main}
    for k in index.links.values():
        if k.role == backup:  # carries nothing normally: sized like the site's main uplink
            q[k.link_id] = q.get(main_of[k.end_a], 0.0)
    elements = sorted([*index.links, *index.of_type(index.aggregation_type)])
    floor = statistics.median(q.get(e, 0.0) for e in elements) * cap.min_fraction_of_median
    _size_standby_rings(q, [k.link_id for k in index.links.values() if k.role == ring], floor)
    return {
        "modeled": True,
        "description": (
            "MODELED transport capacity per link and aggregation node: its no-fault training-week "
            "load quantile x headroom (the cell-capacity rule). Not a real network's capacity."
        ),
        "train_days": [d.isoformat() for d in days],
        "capacity": {e: max(q.get(e, 0.0), floor) * cap.headroom for e in elements},
    }


def _size_standby_rings(q: dict[str, float], rings: list[str], floor: float) -> None:
    """A ring link carrying almost nothing normally (below `floor`) stands by for a failure:
    sized like the ring links that carry traffic (their median), as a ring's links are built
    alike, instead of by its own near-silent load (Milestone 10 fix, DECISIONS.md 2026-12-24)."""
    active = [q[k] for k in rings if q.get(k, 0.0) >= floor]
    for k in rings:
        if active and q.get(k, 0.0) < floor:
            q[k] = statistics.median(active)


def _quantile(values: list[float], p: float) -> float:
    return float(pl.Series(values).quantile(p, interpolation="linear") or 0.0)


def _q(rho: float, loads: Loads) -> float:
    """The queueing slowdown at utilisation `rho` (module docstring)."""
    if rho <= loads.onset:
        return 1.0
    return (1 - loads.onset) / (1 - min(rho, loads.max_utilisation))


def congestion(
    index: topology.Index, failed: frozenset[str], loads: Loads, at: datetime
) -> dict[str, tuple[float, float]]:
    """Per site that still reaches the core while `failed` is down at `at`: its (traffic,
    latency) multipliers from congestion, relative to no failure; sites without any are left
    out. KeyError if `loads` has no traffic for `at`."""
    by_site = loads.by_interval[at]
    sites = index.of_type(index.site_type)
    normal = index.normal_routes
    now = {s: index.route(s, failed) for s in sites}
    rho_normal = _utilisation(element_loads(normal, by_site), loads)
    rho_now = _utilisation(element_loads(now, by_site), loads)
    out = {}
    for site in sites:
        route = now[site]
        if route is None:
            continue
        worst_now = max((rho_now[e] for e in route[1:-1]), default=0.0)
        worst_normal = max((rho_normal[e] for e in (normal[site] or ())[1:-1]), default=0.0)
        latency = max(1.0, _q(worst_now, loads) / _q(worst_normal, loads))
        traffic = min(1.0, _carried(worst_now) / _carried(worst_normal))
        if (traffic, latency) != (1.0, 1.0):
            out[site] = (traffic, latency)
    return out


def _carried(rho: float) -> float:
    """The share of offered traffic an element at utilisation `rho` carries."""
    return 1.0 if rho <= 1 else 1 / rho


def _utilisation(element_load: Mapping[str, float], loads: Loads) -> dict[str, float]:
    return defaultdict(float, {e: v / loads.capacity[e] for e, v in element_load.items()})


def load(
    data_dir: Path,
    split: splits.Split,
    index: topology.Index,
    *,
    onset: float,
    final_eval: bool = False,
) -> Loads:
    """The `Loads` for a split's whole schedule: its processed days' traffic and the
    calibrated capacities, transport and cell (ValueError if calibrated on other links than the
    topology's). The test split only for the final evaluation (Rule 7)."""
    if split is splits.Split.TEST and not final_eval:
        raise ValueError("test-week traffic is read once, for the final numbers")
    path = data_dir / "processed" / CALIBRATION_FILE
    if not path.exists():
        raise FileNotFoundError(f"{path} missing: run `make calibrate-transport`")
    calib = json.loads(path.read_text(encoding="utf-8"))
    links = integrity.sha256_file(data_dir / "processed" / topology.LINKS_FILE)
    if calib.get("topology_links_sha256") != links:  # capacities are keyed by link ID
        raise ValueError(
            f"{path.name} was calibrated on other links: run `make calibrate-transport`"
        )
    params = kpi_model.load_params()
    days = data_prep.processed_days(data_dir, split)
    if missing := [d.isoformat() for d in splits.days(split) if d not in days]:
        raise FileNotFoundError(f"{split} days not processed: {missing[:3]}; run `make data`")
    frame = pl.concat([pl.read_parquet(p) for p in days.values()])
    return Loads(
        by_interval=_by_interval(site_loads(frame, index, params.load_kpi)),
        capacity=calib["capacity"],
        onset=onset,
        max_utilisation=params.latency_ms.max_utilisation,
        cells=_cell_utilisation(
            frame, index, params.load_kpi, kpi_model.load_calibration(data_dir)["capacity"]
        ),
    )


def run(data_dir: Path) -> dict[str, Any]:
    """Calibrate on every processed training day; write `transport_calibration.json`."""
    processed = data_dir / "processed"
    index = topology.load_index(processed)
    params = kpi_model.load_params()
    days = data_prep.require_processed_days(data_dir, splits.Split.TRAIN)
    frame = pl.concat([pl.read_parquet(p) for p in days.values()])
    calib = calibrate(days, frame, index, params)
    calib["inputs_sha256"] = {d.isoformat(): integrity.sha256_file(p) for d, p in days.items()}
    calib["topology_links_sha256"] = integrity.sha256_file(processed / topology.LINKS_FILE)
    out = processed / CALIBRATION_FILE
    out.write_text(json.dumps(calib, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    log.info(
        "MODELED transport capacity for %d elements from %d training day(s) -> %s",
        len(calib["capacity"]),
        len(days),
        out,
    )
    return calib


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawTextHelpFormatter)
    ap.add_argument("--data-dir", type=Path, default=Path("data"))
    args = ap.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
    try:
        run(args.data_dir)
    except (FileNotFoundError, ValueError) as exc:
        log.error("%s", exc)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
