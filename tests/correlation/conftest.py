"""Shared fixtures for the correlator's tests: alarms on the small SYNTHETIC topology in
`tests.factories` (AGG-1: SITE-1 = CELL-1-1, CELL-1-2; SITE-2 = CELL-2-1; AGG-2: SITE-3 =
CELL-3-1), `t(i)` = the i-th 10-minute interval from `ALARM_AT`. Evidence is written directly
(`evidence.COLUMNS`): traffic 1.0, load 0.5, load at baseline, unless a fixture says otherwise."""

from __future__ import annotations

from collections.abc import Iterable
from datetime import datetime

import polars as pl

from common.alarms import AlarmMessage
from common.changes import ChangeEvent
from common.power import PowerEvent
from common.telemetry import INTERVAL
from correlation.config import Settings
from correlation.evidence import COLUMNS
from correlation.group import Incident, group
from correlation.pipeline import Correlated
from correlation.rank import Inputs, Ranking, rank
from producer import topology
from tests.factories import ALARM_AT, INDEX, MESH_LINKS, alarm_message

SETTINGS = Settings.model_validate(
    {
        "window": 1,
        "settle": 6,
        "weights": {"signature": 1, "coverage": 1, "purity": 1},
        "split": True,
        "keep_overload": True,
        "battery_lookback": 24,
    }
)


def t(i: int) -> datetime:
    return ALARM_AT + i * INTERVAL


def alarm(cell: str, i: int, *, run: str = "run-1", detector: str = "detector/1") -> AlarmMessage:
    return alarm_message(run=run, at=t(i), cell_id=cell, detector_version=detector)


def correlate(batch: list[AlarmMessage], until: int = 100) -> list[Incident]:
    return group(batch, INDEX, settings=SETTINGS, until=t(until))


NORMAL = {"traffic_ratio": 1.0, "load_ratio": 0.5, "load_vs_baseline": 1.0}
HOT = {"traffic_ratio": 1.3, "load_ratio": 0.95, "load_vs_baseline": 1.5}  # overloaded
SITE, CELL = INDEX.site_type, INDEX.cell_type

Override = dict[tuple[str, int], dict[str, float]]


def evidence(
    overrides: Override,
    intervals: Iterable[int] = range(-2, 8),
    *,
    index: topology.Index = INDEX,
) -> pl.DataFrame:
    """Every cell of `index` at every interval: NORMAL, with `(cell, i)` overrides."""
    rows = [
        {"cell_id": c, "interval_start": t(i), **NORMAL, **overrides.get((c, i), {})}
        for c in index.of_type(CELL)
        for i in intervals
    ]
    return pl.DataFrame(rows).select(COLUMNS)


def inputs(overrides: Override, changes: tuple[ChangeEvent, ...] = ()) -> Inputs:
    return Inputs(INDEX, evidence(overrides), changes, SETTINGS, ())


def correlated(
    alarms: list[AlarmMessage], overrides: Override, changes: tuple[ChangeEvent, ...] = ()
) -> Correlated:
    """The one incident `alarms` form, ranked on `evidence(overrides)` and `changes`."""
    (incident,) = correlate(alarms)
    return Correlated(incident, rank(incident, alarms, inputs(overrides, changes)))


def ranked(
    alarms: list[AlarmMessage], overrides: Override, changes: tuple[ChangeEvent, ...] = ()
) -> Ranking:
    return correlated(alarms, overrides, changes).ranking


# Milestone 10: INDEX's nodes with transport links. SITE-2 is dual-homed (backup to AGG-2); a
# ring link joins AGG-1 and AGG-2; both have a core uplink.
MESH = topology.Index(INDEX.nodes.values(), MESH_LINKS)


def mesh_inputs(overrides: Override, power: tuple[PowerEvent, ...] = ()) -> Inputs:
    return Inputs(MESH, evidence(overrides), (), SETTINGS, power)


def correlated_on_mesh(
    alarms: list[AlarmMessage], overrides: Override, power: tuple[PowerEvent, ...] = ()
) -> Correlated:
    """The one incident `alarms` form on MESH, ranked on `evidence(overrides)` and `power`."""
    (incident,) = group(alarms, MESH, settings=SETTINGS, until=t(100))
    return Correlated(incident, rank(incident, alarms, mesh_inputs(overrides, power)))


def ranked_on_mesh(
    alarms: list[AlarmMessage], overrides: Override, power: tuple[PowerEvent, ...] = ()
) -> Ranking:
    return correlated_on_mesh(alarms, overrides, power).ranking


def each(cells: Iterable[str], intervals: Iterable[int], **values: float) -> Override:
    return {(c, i): values for c in cells for i in intervals}


def alarms(cells: Iterable[str], intervals: Iterable[int]) -> list[AlarmMessage]:
    return [alarm(c, i) for c in cells for i in intervals]
