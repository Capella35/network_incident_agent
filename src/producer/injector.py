"""SYNTHETIC fault injection (milestone 2, step 2).

    python -m producer.injector --split validation      # or: make inject ARGS="--split validation"
    python -m producer.injector --split validation --holdout   # the hold-out schedule

Builds a seeded fault **schedule** per split from `injector_config.yaml`: fault type (by
weight), root node at one of the type's root levels (`faults.yaml`), onset, duration, severity,
and effect magnitudes; faults never overlap on a shared cell. The same seed, config, and topology
always give the same schedule (and the same `fingerprint`), so the replay regenerates it instead
of reading any file.

Effects are physical and come only from the injector's own parameters, never from the fault
signatures (Rule 15, enforced by tests/test_import_boundaries.py): traffic is scaled before the
modeled KPIs are computed, latency after (see the config for the formula). A cell carries no more
than its MODELED capacity, or its normal traffic if that is higher (milestone 15): of a higher
demand the excess is lost, while latency and drops follow the demand. A **transport** fault
(milestone 10: a failed aggregation node or one or two cut links) affects the sites its failure
leaves without a path to the core (they lose their traffic) or reroutes (slower by the extra
hops), from the topology's own routing (`topology.Index`; MODELED). Every fault records its
**impact**: `isolated` (some cells lose service), `degraded` (cells affected, service kept) or
`none` (no visible service effect: e.g. a cut rerouted around, at most a reroute delay
under `degraded_latency_min`).

`write_ground_truth` saves the schedule to `data/processed/ground_truth/<split>-<seed>.parquet`
(+ a `.meta.json` with its fingerprint) for `src/evaluation/` only (Rule 6). The injector also
produces the **change events** (operational data: one before each config push, plus harmless
decoys) and, since milestone 11, the **power events** (SYNTHETIC dying gasps from failed sites,
some lost, plus false ones; since milestone 15 also "running on battery" alarms), which the
replay writes to Postgres for its run.

Milestone 11: a second validation schedule, the **hold-out** (`holdout_seed`: the same days,
other faults), judges fixes that were built against the tuning one. It is chosen only inside
`with holdout():`, which only the reports' and this module's `--holdout` enter, so no tuning
program can read it. Each milestone that judges fixes takes a fresh seed (milestone 12's is the
current one); a used hold-out is not read again (specs/00-overview.md).

Milestone 13: `with validation_seed(n):` gives the validation weeks any other seed's schedule,
in memory only, for the evaluation on many schedules (`evaluation.many_schedules`).
"""

from __future__ import annotations

import argparse
import contextvars
import hashlib
import json
import logging
import math
import random
import sys
from collections import Counter
from collections.abc import Callable, Iterable, Iterator, Sequence
from contextlib import contextmanager
from dataclasses import asdict, dataclass, replace
from datetime import date, datetime
from enum import StrEnum
from importlib.resources import files
from pathlib import Path
from typing import Any

import polars as pl
import psycopg
from pydantic import Field, model_validator

from common import splits, telemetry
from common.changes import ChangeEvent
from common.domain import load_domain
from common.domain.loader import FrozenModel, read_config, require_ordered
from common.power import PowerEvent, PowerKind
from common.reports import FieldReport
from producer import integrity, manifest, milan, reports, topology, transport_load
from producer.kpi_model import CALIBRATION_FILE as CELL_CALIBRATION

log = logging.getLogger("producer.injector")

INTERVAL = telemetry.INTERVAL
GROUND_TRUTH_DIR = "ground_truth"  # under data/processed/; read only by src/evaluation/
CHANGE_DESCRIPTION = "Configuration change (SYNTHETIC)"
POWER_DESCRIPTIONS = {
    PowerKind.DYING_GASP: "Dying gasp: mains power lost (SYNTHETIC)",
    PowerKind.ON_BATTERY: "Running on battery: mains power lost (SYNTHETIC)",
}
_MAX_TRIES = 200  # placement attempts per fault before giving up on that slot


class InjectorError(RuntimeError):
    pass


# --- Config ----------------------------------------------------------------------------------


class Impact(StrEnum):
    """What a fault did to the cells (module docstring); ground truth, evaluation only."""

    ISOLATED = "isolated"
    DEGRADED = "degraded"
    NONE = "none"


class OverloadParams(FrozenModel):
    """A fault that is demand over the cells' MODELED capacity (milestone 15)."""

    peak: tuple[float, float]  # the busiest cell's highest demand, as a share of its capacity
    min_intervals: int = Field(ge=1)  # at or above capacity for at least this long,
    min_cell_share: float = Field(gt=0, le=1)  # on at least this share of the root's cells

    @model_validator(mode="after")
    def _ordered(self) -> OverloadParams:
        require_ordered(peak=self.peak)
        if self.peak[0] < 1:
            raise ValueError("an overload's peak is at least the capacity (1)")
        return self

    def met_by(self, demand: Sequence[Sequence[float]]) -> bool:
        """Whether `demand` (per cell of the root: its share of capacity per interval) is an
        overload."""
        over = sum(sum(d >= 1 for d in cell) >= self.min_intervals for cell in demand)
        return over >= math.ceil(self.min_cell_share * len(demand))


class TypeParams(FrozenModel):
    weight: float = Field(gt=0)
    duration: tuple[int, int]
    traffic_factor: tuple[float, float]  # on a transport fault: the isolated sites' cells;
    # with `overload`: the limits of the factor its peak demand needs
    latency_factor: tuple[float, float] = (1.0, 1.0)
    ramp: tuple[int, int] = (1, 1)
    transport: bool = False  # effect from reachability over the transport links (milestone 10)
    dying_gasp: float = Field(default=0.0, ge=0, le=1)  # P(the failed site's gasp arrives) (M11)
    overload: OverloadParams | None = None

    @model_validator(mode="after")
    def _ordered(self) -> TypeParams:
        require_ordered(
            **{
                n: getattr(self, n)
                for n in ("duration", "traffic_factor", "latency_factor", "ramp")
            }
        )
        if self.duration[0] < 1 or self.ramp[0] < 1:
            raise ValueError("duration and ramp are at least 1 interval")
        if self.overload and self.duration[0] < self.overload.min_intervals:
            raise ValueError("an overload lasts at least its min_intervals")
        return self


class TransportParams(FrozenModel):
    """The MODELED reroute effects (milestone 10; `specs/milestones/milestone-10.md`)."""

    hop_latency: float = Field(ge=0)  # a rerouted site's latency x (1 + this x extra hops)
    compound_share: float = Field(ge=0, le=1)  # link cuts that cut two links at once
    congestion_onset: float = Field(gt=0, lt=1)  # utilisation above which an element slows
    min_effect: float = Field(ge=0, lt=1)  # a smaller change is neither applied nor recorded


class BatteryParams(FrozenModel):
    """Sites that run on a battery between losing the mains and going down (milestone 15)."""

    seed: int  # draws the sites that have one, the same in every schedule
    site_share: float = Field(ge=0, le=1)
    intervals: tuple[int, int]  # from the mains loss to the site going down
    alarm_arrives: float = Field(ge=0, le=1)
    false_alarms_per_fault: int = Field(ge=0)

    @model_validator(mode="after")
    def _ordered(self) -> BatteryParams:
        require_ordered(intervals=self.intervals)
        if self.intervals[0] < 1:
            raise ValueError("a battery lasts at least 1 interval")
        return self


class ImpactParams(FrozenModel):
    lost_service_max: float = Field(ge=0, le=1)  # traffic factor at or below: service lost
    degraded_latency_min: float = Field(ge=1)  # a reroute this much slower counts as degraded


class Config(FrozenModel):
    seeds: dict[splits.Split, int]
    holdout_seed: int  # the hold-out validation schedule's (`holdout`)
    faults_per_day: tuple[int, int]
    decoy_changes_per_fault: int = Field(ge=0)
    false_gasps_per_fault: int = Field(ge=0)  # milestone 11
    change_lead_intervals: tuple[int, int]
    battery: BatteryParams
    transport: TransportParams
    impact: ImpactParams
    types: dict[str, TypeParams]

    @model_validator(mode="after")
    def _matches_domain(self) -> Config:
        domain = load_domain()
        real = set(domain.real_faults())
        if set(self.types) != real:
            raise ValueError(f"types must be exactly the real fault types {sorted(real)}")
        # the ranker reads `power_loss` (faults.yaml), so the two must agree on who gasps
        if mismatched := sorted(
            t for t, p in self.types.items() if (p.dying_gasp > 0) != domain.fault(t).power_loss
        ):
            raise ValueError(f"dying_gasp > 0 exactly for the power_loss fault types: {mismatched}")
        if set(self.seeds) != set(splits.Split):
            raise ValueError("one seed per split")
        if self.holdout_seed in self.seeds.values():
            raise ValueError("the hold-out seed must differ from every split's")
        return self


_HOLDOUT = contextvars.ContextVar("holdout", default=False)
_SEED: contextvars.ContextVar[int | None] = contextvars.ContextVar("validation_seed", default=None)


@contextmanager
def holdout(on: bool = True) -> Iterator[None]:
    """Within this block, the validation weeks carry the hold-out schedule if `on`, else the
    tuning one (`load_config`)."""
    token = _HOLDOUT.set(on)
    try:
        yield
    finally:
        _HOLDOUT.reset(token)


def holdout_selected() -> bool:
    return _HOLDOUT.get()


@contextmanager
def validation_seed(seed: int) -> Iterator[None]:
    """Within this block, the validation weeks carry `seed`'s schedule (`load_config`). It has no
    ground-truth file (`check_schedule` expects none). Raises ValueError for a seed of the
    config: those schedules are read from their files."""
    cfg = load_config()
    if seed in {*cfg.seeds.values(), cfg.holdout_seed}:
        raise ValueError(f"seed {seed} is one of injector_config.yaml's schedules")
    token = _SEED.set(seed)
    try:
        yield
    finally:
        _SEED.reset(token)


def load_config(path: Path | None = None) -> Config:
    """The injector config; inside `validation_seed()` or `holdout()`, with that seed for the
    validation weeks."""
    cfg = read_config(Config, path or files("producer").joinpath("injector_config.yaml"))
    seed = _SEED.get()
    if seed is None and _HOLDOUT.get():
        seed = cfg.holdout_seed
    if seed is None:
        return cfg
    return cfg.model_copy(update={"seeds": {**cfg.seeds, splits.Split.VALIDATION: seed}})


# --- Schedule --------------------------------------------------------------------------------


@dataclass(frozen=True)
class InjectedFault:
    """One SYNTHETIC fault: where, when, how strong. The ground truth for evaluation."""

    fault_id: str
    fault_type: str
    root_node: str
    root_level: str
    cells: tuple[str, ...]
    onset: datetime
    duration: int  # intervals
    severity: str
    traffic_factor: float
    latency_factor: float
    ramp: int
    impact: Impact
    change_id: str | None = None
    # Transport faults (milestone 10): the second link of a compound cut, the sites left without
    # a path, and the rerouted sites with their MODELED latency factors (same order).
    transport: bool = False
    second_root: str | None = None
    isolated_sites: tuple[str, ...] = ()
    rerouted_sites: tuple[str, ...] = ()
    reroute_latency: tuple[float, ...] = ()
    congested_sites: tuple[str, ...] = ()  # slowed or losing traffic on a congested element
    # Where a customer would notice it (field reports): every affected cell, except that a
    # transport fault is noticed at its isolated sites (or, if none, its slowed ones).
    noticed_cells: tuple[str, ...] = ()

    @property
    def failed(self) -> frozenset[str]:
        """What the fault fails: its root, and a compound fault's second link."""
        return _failed(self.root_node, self.second_root)

    @property
    def end(self) -> datetime:
        """Exclusive end of the fault window."""
        return self.onset + self.duration * INTERVAL

    def overlaps(self, other: InjectedFault) -> bool:
        """At the same time on a shared cell, or two transport faults at the same time at all:
        together they could cut off sites neither does alone, which the ground truth would not
        say."""
        same_time = self.onset < other.end and other.onset < self.end
        both_transport = self.transport and other.transport
        return same_time and (both_transport or not set(self.cells).isdisjoint(other.cells))


def _failed(root: str, second: str | None) -> frozenset[str]:
    return frozenset({root} if second is None else {root, second})


def _roots(index: topology.Index, level: str) -> list[str]:
    """Nodes of a level that have at least one cell under them (a fault must affect something),
    or every link at the transport level (a cut may affect nothing: impact `none`)."""
    if level == load_domain().transport_type().name:
        return sorted(index.links)
    roots = [n for n in index.of_type(level) if index.cells_under(n)]
    if not roots:
        raise InjectorError(f"no {level} with cells in the topology to root a fault on")
    return roots


@dataclass(frozen=True)
class _Where:
    """Where a fault takes effect: its cells, the transport details, and its impact."""

    cells: tuple[str, ...]
    noticed_cells: tuple[str, ...]
    impact: Impact
    isolated_sites: tuple[str, ...] = ()
    rerouted_sites: tuple[str, ...] = ()
    reroute_latency: tuple[float, ...] = ()
    congested_sites: tuple[str, ...] = ()


Steps = list[dict[str, tuple[float, float]]]  # per interval: site -> (traffic, latency) factors


def _steps(
    index: topology.Index,
    loads: transport_load.Loads,
    failed: frozenset[str],
    *,
    traffic_factor: float,
    hops: dict[str, float],
    window: Sequence[datetime],
    min_effect: float,
) -> Steps:
    """A transport fault's multipliers per interval: its isolated sites' traffic x
    `traffic_factor`; a rerouted site's latency x its extra-hop factor (`hops`); congestion from
    the rerouted load on top (`transport_load.congestion`); a change under `min_effect` (below
    what any KPI would show) is dropped, so the ground truth never lists a site nothing visible
    happened to. The one place both the impact and
    the telemetry effects come from, so they never disagree."""
    isolated = index.isolated_by(failed)
    out: Steps = []
    for at in window:
        jam = transport_load.congestion(index, failed, loads, at)
        per = {s: (traffic_factor, 1.0) for s in isolated}
        for site in sorted(hops.keys() | jam.keys()):
            traffic, latency = jam.get(site, (1.0, 1.0))
            latency *= hops.get(site, 1.0)
            if traffic < 1 - min_effect or latency > 1 + min_effect:
                per[site] = (traffic, latency)
        out.append(per)
    return out


def _window(onset: datetime, duration: int) -> list[datetime]:
    return [onset + k * INTERVAL for k in range(duration)]


def _transport_effect(
    index: topology.Index,
    failed: frozenset[str],
    cfg: Config,
    *,
    loads: transport_load.Loads,
    window: Sequence[datetime],
    traffic_factor: float,
) -> _Where:
    """The sites `failed` cuts off, reroutes (MODELED extra-hop latency) or congests during
    `window`, and the fault's impact."""
    rerouted, latency = [], []
    for site in index.rerouted_by(failed):
        normal, now = index.route(site), index.route(site, failed)
        extra = max(0, (len(now or ()) - len(normal or ())) // 2)  # a route is node, link, ...
        rerouted.append(site)
        latency.append(1 + cfg.transport.hop_latency * extra)
    hops = dict(zip(rerouted, latency, strict=True))
    steps = _steps(
        index,
        loads,
        failed,
        traffic_factor=traffic_factor,
        hops=hops,
        window=window,
        min_effect=cfg.transport.min_effect,
    )
    isolated = index.isolated_by(failed)
    dip = cfg.transport.min_effect  # a smaller traffic loss shows in no KPI (`_steps`)
    affected = sorted({s for per in steps for s in per})
    congested = sorted(
        {
            s
            for per in steps
            for s, (tm, lm) in per.items()
            if s not in isolated and (tm < 1 - dip or lm > hops.get(s, 1.0))
        }
    )
    serious = any(
        tm < 1 - dip or lm >= cfg.impact.degraded_latency_min
        for per in steps
        for s, (tm, lm) in per.items()
        if s not in isolated
    )
    impact = Impact.ISOLATED if isolated else Impact.DEGRADED if serious else Impact.NONE
    cells = tuple(sorted(c for s in affected for c in index.cells_under(s)))
    lost = tuple(c for s in isolated for c in index.cells_under(s))
    return _Where(
        cells=cells,
        noticed_cells=lost or (cells if impact is Impact.DEGRADED else ()),
        impact=impact,
        isolated_sites=isolated,
        rerouted_sites=tuple(rerouted),
        reroute_latency=tuple(latency),
        congested_sites=tuple(congested),
    )


def _overload_starts(
    slots: Sequence[datetime],
    normal: Sequence[Sequence[float]],
    overload: OverloadParams,
    *,
    limits: tuple[float, float],
    duration: int,
    peak: float,
) -> list[tuple[datetime, float]]:
    """The onsets on one day (`slots`) from which `duration` intervals of demand peaking at `peak`
    are an overload of the root's cells (`normal`: their no-fault utilisation at `slots`), each with
    the traffic factor it takes; only factors within `limits`."""
    low, high = limits
    found = []
    for i in range(len(slots) - duration + 1):
        usual = [cell[i : i + duration] for cell in normal]
        busiest = max(max(cell) for cell in usual)
        if not low * busiest <= peak <= high * busiest:
            continue
        factor = peak / busiest
        if overload.met_by([[factor * u for u in cell] for cell in usual]):
            found.append((slots[i], factor))
    return found


def _draw(
    rng: random.Random,
    slots: Sequence[datetime],
    index: topology.Index,
    cfg: Config,
    fid: str,
    *,
    pairs: Sequence[tuple[str, str]],
    loads: transport_load.Loads,
) -> InjectedFault | None:
    """One candidate fault on one day (the caller rejects it if it overlaps another), or None if
    its demand cannot overload the drawn root that day."""
    names = sorted(cfg.types)
    ftype = rng.choices(names, [cfg.types[t].weight for t in names])[0]
    fault, params = load_domain().fault(ftype), cfg.types[ftype]
    level = rng.choice(fault.root_levels)
    second = None
    if (
        level == load_domain().transport_type().name
        and pairs
        and (rng.random() < cfg.transport.compound_share)
    ):
        root, second = rng.choice(pairs)
    else:
        root = rng.choice(_roots(index, level))
    duration = rng.randint(*params.duration)
    if params.overload:
        day = loads.cells.filter(pl.col("interval_start").is_between(slots[0], slots[-1]))
        starts = _overload_starts(
            slots,
            [day[c].to_list() for c in index.cells_under(root)],
            params.overload,
            limits=params.traffic_factor,
            duration=duration,
            peak=rng.uniform(*params.overload.peak),
        )
        if not starts:
            return None
        onset, traffic_factor = rng.choice(starts)
    else:
        onset = slots[rng.randrange(len(slots) - duration + 1)]
        traffic_factor = rng.uniform(*params.traffic_factor)
    if params.transport:
        where = _transport_effect(
            index,
            _failed(root, second),
            cfg,
            loads=loads,
            window=_window(onset, duration),
            traffic_factor=traffic_factor,
        )
    else:
        cells = index.cells_under(root)
        lost = traffic_factor <= cfg.impact.lost_service_max
        where = _Where(cells, cells, Impact.ISOLATED if lost else Impact.DEGRADED)
    return InjectedFault(
        fault_id=fid,
        fault_type=ftype,
        root_node=root,
        root_level=level,
        onset=onset,
        duration=duration,
        severity=str(rng.choice(fault.severities)),
        traffic_factor=traffic_factor,
        latency_factor=rng.uniform(*params.latency_factor),
        ramp=rng.randint(*params.ramp),
        transport=params.transport,
        second_root=second,
        **asdict(where),
    )


def schedule(
    split: splits.Split,
    index: topology.Index,
    cfg: Config,
    *,
    loads: transport_load.Loads,
    final_eval: bool = False,
) -> list[InjectedFault]:
    """The split's fault schedule. Deterministic in (split seed, config, topology, and the
    split's traffic, which sets where rerouted load congests and when demand can overload a cell:
    `loads`)."""
    if split is splits.Split.TEST and not final_eval:
        raise InjectorError("test-week faults are generated once, for the final numbers")
    seed = cfg.seeds[split]
    rng = random.Random(seed)  # noqa: S311 - seeded simulation, reproducible on purpose
    change = load_domain().entity("ChangeEvent")
    placed: list[InjectedFault] = []
    n_changes = 0
    pairs = index.compound_pairs()
    for day in splits.days(split):
        slots = milan.day_intervals(day)
        for _ in range(rng.randint(*cfg.faults_per_day)):
            fid = f"{split}-{seed}-{len(placed):03d}"
            tries = (
                _draw(rng, slots, index, cfg, fid, pairs=pairs, loads=loads)
                for _ in range(_MAX_TRIES)
            )
            f = next(
                (c for c in tries if c is not None and not any(c.overlaps(p) for p in placed)),
                None,
            )
            if f is None:
                log.warning("%s: no free slot for a fault on %s; skipped", split, day)
                continue
            if load_domain().fault(f.fault_type).needs_change_event:
                n_changes += 1
                f = replace(f, change_id=change.make_id(n=n_changes))
            placed.append(f)
    return placed


def _random_site_slots(
    rng: random.Random, sites: Sequence[str], split: splits.Split, n: int
) -> list[tuple[str, datetime]]:
    """`n` random (site, interval) draws over the split's days: decoy changes, false power
    events."""
    slots = [t for day in splits.days(split) for t in milan.day_intervals(day)]
    return [(rng.choice(sites), rng.choice(slots)) for _ in range(n)]


def change_events(
    faults: Sequence[InjectedFault], index: topology.Index, cfg: Config, split: splits.Split
) -> list[ChangeEvent]:
    """One change before each config push (`change_lead_intervals` earlier) + random decoys."""
    # own stream, so decoys never shift the schedule; seeded simulation, not cryptography
    rng = random.Random(cfg.seeds[split] + 1)  # noqa: S311
    change = load_domain().entity("ChangeEvent")
    real = [
        (f.change_id, f.root_node, f.onset - rng.randint(*cfg.change_lead_intervals) * INTERVAL)
        for f in faults
        if f.change_id is not None
    ]
    decoys = [
        (change.make_id(n=len(real) + 1 + i), site, at)
        for i, (site, at) in enumerate(
            _random_site_slots(
                rng,
                index.of_type(index.site_type),
                split,
                len(faults) * cfg.decoy_changes_per_fault,
            )
        )
    ]
    events = [ChangeEvent(*e) for e in (*real, *decoys)]
    return sorted(events, key=lambda e: (e.applied_at, e.change_id))


def dying_gasps(
    faults: Sequence[InjectedFault], index: topology.Index, cfg: Config, split: splits.Split
) -> list[PowerEvent]:
    """A dying gasp at onset from each failed site, with its type's `dying_gasp` probability,
    plus `false_gasps_per_fault` false ones at random sites and intervals (milestone 11).
    InjectorError if a gasping type's fault is not rooted at a site."""
    # own stream, so gasps never shift the schedule; seeded simulation, not cryptography
    rng = random.Random(cfg.seeds[split] + 2)  # noqa: S311
    real: list[tuple[str, datetime]] = []
    for f in faults:
        p = cfg.types[f.fault_type].dying_gasp
        if p and f.root_level != index.site_type:
            raise InjectorError(
                f"{f.fault_type} has a dying gasp but is rooted at a {f.root_level}"
            )
        if p and rng.random() < p:
            real.append((f.root_node, f.onset))
    sites = index.of_type(index.site_type)
    false = _random_site_slots(rng, sites, split, len(faults) * cfg.false_gasps_per_fault)
    return _power_events((*real, *false), PowerKind.DYING_GASP, first_id=1)


def _power_events(
    sent: Iterable[tuple[str, datetime]], kind: PowerKind, *, first_id: int
) -> list[PowerEvent]:
    """(site, time) pairs as events of `kind`, IDs counting on from `first_id`, in time order."""
    entity = load_domain().entity("PowerEvent")
    events = [
        PowerEvent(entity.make_id(n=n), site, at, kind)
        for n, (site, at) in enumerate(sent, start=first_id)
    ]
    return sorted(events, key=lambda e: (e.sent_at, e.event_id))


def battery_sites(index: topology.Index, cfg: Config) -> list[str]:
    """The sites with a battery: a fixed share, the same in every schedule."""
    sites = sorted(index.of_type(index.site_type))
    rng = random.Random(cfg.battery.seed)  # noqa: S311 - seeded simulation
    return sorted(rng.sample(sites, round(cfg.battery.site_share * len(sites))))


def battery_alarms(
    faults: Sequence[InjectedFault],
    index: topology.Index,
    cfg: Config,
    split: splits.Split,
    *,
    first_id: int,
) -> list[PowerEvent]:
    """A "running on battery" alarm from each site with a battery that loses its power
    (milestone 15), `battery.intervals` before the site goes down (the fault's onset: a schedule
    is the same with or without batteries), with probability `alarm_arrives`; plus false ones at
    random sites with a battery. IDs count on from `first_id`."""
    # own stream, so these alarms shift neither the schedule nor the gasps
    rng = random.Random(cfg.seeds[split] + 4)  # noqa: S311
    battery, domain, sites = cfg.battery, load_domain(), battery_sites(index, cfg)
    sent: list[tuple[str, datetime]] = []
    for f in faults:
        if domain.fault(f.fault_type).power_loss and f.root_node in sites:
            mains_lost = f.onset - rng.randint(*battery.intervals) * INTERVAL
            if rng.random() < battery.alarm_arrives:
                sent.append((f.root_node, mains_lost))
    if sites:
        sent += _random_site_slots(rng, sites, split, len(faults) * battery.false_alarms_per_fault)
    return _power_events(sent, PowerKind.ON_BATTERY, first_id=first_id)


@dataclass(frozen=True)
class Injection:
    """What injecting a day range brings: its faults (ground truth: src/evaluation/ only), the
    operational data the system may see (change events, field reports), and the fingerprint of
    the whole schedule (to check it against the ground truth file)."""

    faults: tuple[InjectedFault, ...] = ()
    change_events: tuple[ChangeEvent, ...] = ()
    field_reports: tuple[FieldReport, ...] = ()
    fingerprint: str = ""  # "": nothing injected
    power_events: tuple[PowerEvent, ...] = ()  # milestone 11


def for_days(
    split: splits.Split,
    days: Sequence[date],
    index: topology.Index,
    cfg: Config,
    *,
    loads: transport_load.Loads,
    final_eval: bool = False,
    report_cfg: reports.Config | None = None,
) -> Injection:
    """The split's faults that touch `days`, with the change events, field reports and power
    events logged on those days (all made from the whole schedule, so a day's do not depend on
    the range), plus each kept fault's own change and dying gasp (either may fall just before
    the first day), and the battery alarms of the hours before (`alarms_in_window`)."""
    whole = schedule(split, index, cfg, loads=loads, final_eval=final_eval)
    start, end = milan.window(days)
    faults, events = in_window(whole, change_events(whole, index, cfg, split), start, end)
    made = reports.generate(
        whole, index, report_cfg or reports.load_config(), split, cfg.seeds[split]
    )
    logged = tuple(r for r in made if start <= r.reported_at < end)
    gasps = dying_gasps(whole, index, cfg, split)
    on_battery = battery_alarms(whole, index, cfg, split, first_id=len(gasps) + 1)
    power = (
        *gasps_in_window(faults, gasps, start, end),
        *alarms_in_window(faults, on_battery, start, end, longest=cfg.battery.intervals[1]),
    )
    return Injection(faults, tuple(events), logged, fingerprint(whole), power)


def in_window(
    faults: Sequence[InjectedFault], events: Sequence[ChangeEvent], start: datetime, end: datetime
) -> tuple[tuple[InjectedFault, ...], list[ChangeEvent]]:
    """Faults overlapping [start, end); change events logged then, plus each kept fault's own
    change (it may fall just before `start`)."""
    kept = tuple(f for f in faults if f.onset < end and f.end > start)
    theirs = {f.change_id for f in kept if f.change_id is not None}
    return kept, [e for e in events if start <= e.applied_at < end or e.change_id in theirs]


def gasps_in_window(
    kept: Sequence[InjectedFault], events: Sequence[PowerEvent], start: datetime, end: datetime
) -> tuple[PowerEvent, ...]:
    """Power events sent in [start, end), plus each `kept` fault's own gasp (sent at its onset,
    which may fall just before `start`)."""
    onsets = {(f.root_node, f.onset) for f in kept}
    return tuple(e for e in events if start <= e.sent_at < end or (e.site_id, e.sent_at) in onsets)


def alarms_in_window(
    kept: Sequence[InjectedFault],
    events: Sequence[PowerEvent],
    start: datetime,
    end: datetime,
    *,
    longest: int,
) -> tuple[PowerEvent, ...]:
    """Battery alarms sent before `end` and at most `longest` intervals before `start` (or before
    the onset of a `kept` fault already running then): true and false ones alike, so what the
    system sees before a day's first fault does not depend on the range."""
    since = min([start, *(f.onset for f in kept)]) - longest * INTERVAL
    return tuple(e for e in events if since <= e.sent_at < end)


def ground_truth_path(processed: Path, split: splits.Split, cfg: Config) -> Path:
    """Where `make inject` writes the split's schedule (its `.meta.json` sits beside it)."""
    return processed / GROUND_TRUTH_DIR / f"{split}-{cfg.seeds[split]}.parquet"


def split_loads(
    data_dir: Path, split: splits.Split, index: topology.Index, cfg: Config, *, final_eval: bool
) -> transport_load.Loads:
    """The traffic and MODELED capacities a split's schedule is made with."""
    return transport_load.load(
        data_dir, split, index, onset=cfg.transport.congestion_onset, final_eval=final_eval
    )


def check_schedule(processed: Path, split: splits.Split, cfg: Config, fp: str) -> None:
    """Refuse a schedule that differs from the ground truth written by `make inject` (config or
    topology changed since): evaluation would score against the wrong labels. A
    `validation_seed()` schedule has no file: nothing to check."""
    if _SEED.get() is not None:
        return
    meta_path = ground_truth_path(processed, split, cfg).with_suffix(".meta.json")
    if not meta_path.exists():
        log.warning('no ground truth for %s yet; run `make inject ARGS="--split %s"`', split, split)
        return
    stored = json.loads(meta_path.read_text(encoding="utf-8")).get("fingerprint")
    if stored != fp:
        raise InjectorError(
            f"{split} schedule differs from its ground truth file (config or topology changed); "
            f're-run `make inject ARGS="--split {split}"`'
        )


def fingerprint(faults: Iterable[InjectedFault]) -> str:
    """SHA-256 of the schedule's content (not of any file): equal iff the schedules are equal."""
    rows = [{**asdict(f), "onset": f.onset.isoformat()} for f in faults]
    return hashlib.sha256(json.dumps(rows, sort_keys=True).encode()).hexdigest()


# --- Effects ---------------------------------------------------------------------------------


def effects(
    faults: Iterable[InjectedFault],
    index: topology.Index,
    loads: transport_load.Loads,
    cfg: Config,
) -> pl.DataFrame:
    """Per (square_id, interval_start): traffic and latency multipliers (product if several).
    A transport fault's come from `_steps`, interval by interval (its `loads`)."""
    cell_squares = {c: sq for sq, c in index.cells_by_square().items()}
    rows: list[tuple[int, datetime, float, float]] = []
    for f in faults:
        for k, per_cell in enumerate(_per_cell(f, index, loads, cfg)):
            intensity = min(1.0, (k + 1) / f.ramp)
            t = f.onset + k * INTERVAL
            rows.extend(
                (_square(cell_squares, c), t, 1 + intensity * (tm - 1), 1 + intensity * (lm - 1))
                for c, (tm, lm) in per_cell.items()
            )
    frame = pl.DataFrame(
        rows,
        schema={
            "square_id": pl.Int32,
            "interval_start": pl.Datetime("ms", "UTC"),
            "traffic_mult": pl.Float64,
            "latency_mult": pl.Float64,
        },
        orient="row",
    )
    return frame.group_by("square_id", "interval_start").agg(
        pl.col("traffic_mult").product(), pl.col("latency_mult").product()
    )


def _per_cell(
    f: InjectedFault, index: topology.Index, loads: transport_load.Loads, cfg: Config
) -> Steps:
    """A fault's full (traffic, latency) multipliers per affected cell, per interval."""
    if not f.transport:
        return [dict.fromkeys(f.cells, (f.traffic_factor, f.latency_factor))] * f.duration
    failed = f.failed
    hops = dict(zip(f.rerouted_sites, f.reroute_latency, strict=True))
    steps = _steps(
        index,
        loads,
        failed,
        traffic_factor=f.traffic_factor,
        hops=hops,
        window=_window(f.onset, f.duration),
        min_effect=cfg.transport.min_effect,
    )
    return [{c: v for s, v in per.items() for c in index.cells_under(s)} for per in steps]


def _square(cell_squares: dict[str, int], cell: str) -> int:
    try:
        return cell_squares[cell]
    except KeyError:
        raise InjectorError(f"{cell} has no Milan square in the topology") from None


def inject(
    traffic: pl.DataFrame,
    fx: pl.DataFrame,
    kpi_model: Callable[[pl.DataFrame], pl.DataFrame],
) -> pl.DataFrame:
    """Traffic x multiplier (the demand) -> `kpi_model` -> latency x multiplier, and the traffic
    and load ratio cut to what the cell carries (`_carried_share`; latency and drops stay the
    demand's). Data-gap rows stay all-zero with null modeled values (0 x anything = 0; null x
    anything = null)."""
    key = ["square_id", "interval_start"]
    scaled = (
        traffic.join(fx.select(*key, "traffic_mult"), on=key, how="left")
        .with_columns(
            pl.col(f) * pl.col("traffic_mult").fill_null(1.0) for f in telemetry.TRAFFIC_FIELDS
        )
        .drop("traffic_mult")
    )
    rows = kpi_model(scaled).join(fx, on=key, how="left")
    share = _carried_share(pl.col("load_ratio"), pl.col("traffic_mult").fill_null(1.0))
    return rows.with_columns(
        pl.col("latency_ms") * pl.col("latency_mult").fill_null(1.0),
        *(pl.col(f) * share for f in (*telemetry.TRAFFIC_FIELDS, "load_ratio")),
    ).drop("traffic_mult", "latency_mult")


def _carried_share(demand: pl.Expr, mult: pl.Expr) -> pl.Expr:
    """The share of its demand (relative to capacity) a cell carries under a fault that multiplies
    its traffic by `mult`: up to the capacity, or its normal traffic if that is higher. 1 where the
    fault adds no traffic."""
    most = pl.max_horizontal(pl.lit(1.0), demand / mult)
    return pl.when((mult > 1) & (demand > most)).then(most / demand).otherwise(1.0)


# --- Outputs ---------------------------------------------------------------------------------


def _ground_truth_frame(faults: Sequence[InjectedFault]) -> pl.DataFrame:
    domain = load_domain()
    sites = pl.List(pl.String)
    return pl.DataFrame(
        [{**asdict(f), "end": f.end, "team": domain.fault(f.fault_type).team} for f in faults],
        schema_overrides={
            "onset": pl.Datetime("ms", "UTC"),
            "end": pl.Datetime("ms", "UTC"),
            "impact": pl.String,
            "change_id": pl.String,
            "second_root": pl.String,
            "cells": sites,
            "isolated_sites": sites,
            "rerouted_sites": sites,
            "noticed_cells": sites,
            "congested_sites": sites,
            "reroute_latency": pl.List(pl.Float64),
        },
    )


def made_from(processed: Path) -> dict[str, str]:
    """The hashes of the topology links and the MODELED calibrations (transport, and since
    milestone 15 the cells') a schedule is made with, for every report to record."""
    return {
        "topology_links_sha256": integrity.sha256_file(processed / topology.LINKS_FILE),
        "transport_calibration_sha256": integrity.sha256_file(
            processed / transport_load.CALIBRATION_FILE
        ),
        "kpi_calibration_sha256": integrity.sha256_file(processed / CELL_CALIBRATION),
    }


def write_ground_truth(
    faults: Sequence[InjectedFault],
    split: splits.Split,
    cfg: Config,
    processed: Path,
    *,
    sources: dict[str, str],
) -> Path:
    """Write the schedule for src/evaluation/ (Rule 6), with a sidecar of what made it:
    `sources` are the input files' hashes (`made_from`). Never over a test schedule: it is
    generated once, for the final numbers (Rule 7). Never another schedule over a hold-out's: it
    is the record of a judgment (InjectorError for both)."""
    seed = cfg.seeds[split]
    path = ground_truth_path(processed, split, cfg)
    if split is splits.Split.TEST and path.exists():
        raise InjectorError(f"{path.name} exists: the test schedule is written once (Rule 7)")
    sidecar = path.with_suffix(".meta.json")
    if holdout_selected() and sidecar.exists():
        kept = json.loads(sidecar.read_text(encoding="utf-8"))["fingerprint"]
        if kept != fingerprint(faults):
            raise InjectorError(
                f"{path.name} holds another schedule ({kept[:8]}), made by an earlier injector: "
                "a hold-out is never replaced; give `holdout_seed` a fresh seed"
            )
    path.parent.mkdir(parents=True, exist_ok=True)
    _ground_truth_frame(faults).write_parquet(path)
    manifest.save(
        sidecar,
        {
            "synthetic": True,
            "split": str(split),
            "seed": seed,
            "faults": len(faults),
            "fingerprint": fingerprint(faults),
            "config": cfg.model_dump(mode="json"),
            "made_from": sources,
        },
    )
    return path


def write_change_events(
    conn: psycopg.Connection[Any], replay_run_id: str, events: Sequence[ChangeEvent]
) -> None:
    """Upsert a run's change events (operational data, not ground truth)."""
    with conn.transaction(), conn.cursor() as cur:
        cur.executemany(
            "INSERT INTO change_events (replay_run_id, change_id, site_id, applied_at, description)"
            " VALUES (%s, %s, %s, %s, %s) ON CONFLICT (replay_run_id, change_id, site_id)"
            " DO UPDATE SET applied_at = EXCLUDED.applied_at, description = EXCLUDED.description",
            [
                (replay_run_id, e.change_id, e.site_id, e.applied_at, CHANGE_DESCRIPTION)
                for e in events
            ],
        )


def write_power_events(
    conn: psycopg.Connection[Any], replay_run_id: str, events: Sequence[PowerEvent]
) -> None:
    """Upsert a run's power events (operational data, not ground truth)."""
    with conn.transaction(), conn.cursor() as cur:
        cur.executemany(
            "INSERT INTO power_events"
            " (replay_run_id, event_id, site_id, sent_at, kind, description)"
            " VALUES (%s, %s, %s, %s, %s, %s) ON CONFLICT (replay_run_id, event_id)"
            " DO UPDATE SET site_id = EXCLUDED.site_id, sent_at = EXCLUDED.sent_at,"
            " kind = EXCLUDED.kind, description = EXCLUDED.description",
            [
                (
                    replay_run_id,
                    e.event_id,
                    e.site_id,
                    e.sent_at,
                    e.kind,
                    POWER_DESCRIPTIONS[e.kind],
                )
                for e in events
            ],
        )


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawTextHelpFormatter)
    ap.add_argument("--data-dir", type=Path, default=Path("data"))
    ap.add_argument("--split", type=splits.Split, required=True, choices=list(splits.Split))
    ap.add_argument("--final-eval", action="store_true", help="allow the test split (Rule 7)")
    ap.add_argument("--holdout", action="store_true", help="the hold-out validation schedule")
    args = ap.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
    if args.holdout and args.split is not splits.Split.VALIDATION:
        log.error("--holdout is a validation schedule: use it with --split validation")
        return 1
    if args.holdout:
        with holdout():
            return _write(args.data_dir, args.split, final_eval=False)
    return _write(args.data_dir, args.split, final_eval=args.final_eval)


def _write(data_dir: Path, split: splits.Split, *, final_eval: bool) -> int:
    processed = data_dir / "processed"
    try:
        cfg = load_config()
        index = topology.load_index(processed)
        loads = split_loads(data_dir, split, index, cfg, final_eval=final_eval)
        faults = schedule(split, index, cfg, loads=loads, final_eval=final_eval)
        path = write_ground_truth(faults, split, cfg, processed, sources=made_from(processed))
    except (InjectorError, FileNotFoundError, ValueError) as exc:  # ValueError: bad config
        log.error("%s", exc)
        return 1
    counts = dict(sorted(Counter(f.fault_type for f in faults).items()))
    impacts = dict(sorted(Counter(str(f.impact) for f in faults).items()))
    log.info(
        "%s: %d SYNTHETIC faults %s, impact %s -> %s",
        split,
        len(faults),
        counts,
        impacts,
        path,
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
