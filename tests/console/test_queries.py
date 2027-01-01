from __future__ import annotations

from dataclasses import dataclass
from typing import Any

import polars as pl

from agent.service import EVAL_OPERATOR
from common import telemetry
from common.power import PowerKind
from console import queries
from correlation.rank import evidence_lookback
from streaming import features
from tests.agent.conftest import FakeDb
from tests.factories import flat_baseline, telemetry_frame


@dataclass
class _Cursor:
    rows: list[tuple[Any, ...]]

    def fetchall(self) -> list[tuple[Any, ...]]:
        return self.rows


class FakeConn:
    """Answers the telemetry query with fixed rows and records its parameters."""

    def __init__(self, rows: pl.DataFrame) -> None:
        self.rows = rows.select(list(telemetry.ROW_SCHEMA)).rows()
        self.params: tuple[Any, ...] = ()

    def execute(self, _query: Any, params: tuple[Any, ...]) -> _Cursor:
        self.params = params
        return _Cursor(self.rows)


def test_evidence_frame_reads_the_incidents_cells_around_its_span() -> None:
    rows = telemetry_frame(n_cells=2, n_intervals=4)
    cells = sorted(rows["cell_id"].unique())
    first, last = rows["interval_start"].min(), rows["interval_start"].max()
    inc = {"replay_run_id": "r", "affected_cells": cells, "opened_at": first, "updated_at": last}
    conn = FakeConn(rows)
    spec = features.Spec(features.load_config(), flat_baseline(cells))
    got = queries.evidence_frame(conn, inc, spec)
    assert conn.params == (
        "r",
        cells,
        first - evidence_lookback(),
        last + queries.EVIDENCE_AFTER,
    )
    assert got.columns == ["cell_id", "interval_start", *queries.EVIDENCE_COLUMNS]
    assert got.height == rows.height
    wide = queries.wide(got, "traffic_ratio")
    assert wide.columns == ["interval_start", *cells]
    assert wide.height == 4 and wide["interval_start"].is_sorted()


def test_power_events_read_the_incidents_sites_over_the_evidence_range() -> None:
    first = telemetry_frame(n_cells=1, n_intervals=1)["interval_start"].min()
    inc = {"replay_run_id": "r", "affected_cells": ["CELL-1-1"], "opened_at": first}
    inc["updated_at"] = first
    db = FakeDb({"FROM power_events": [{"event_id": "PWR-1"}]})
    assert queries.power_events(db, inc) == [{"event_id": "PWR-1"}]
    _, params = db.asked[-1]
    start, end = first - evidence_lookback(), first + queries.EVIDENCE_AFTER
    # a battery alarm comes up to `battery_lookback` (24) intervals before the outage
    assert params == ("r", start - 24 * telemetry.INTERVAL, end, ["CELL-1-1"])


def test_battery_only_sites_lost_service_after_an_alarm_and_without_a_gasp() -> None:
    opened = telemetry_frame(n_cells=1, n_intervals=1)["interval_start"].min()
    site_of = {f"CELL-{n}-1": f"SITE-{n}" for n in range(1, 7)}

    def sent(site: str, kind: PowerKind, at: int) -> dict[str, Any]:
        when = opened + at * telemetry.INTERVAL
        return {"event_id": f"{site}{at}", "site_id": site, "kind": str(kind), "sent_at": when}

    def cell(n: int, *ratios: float, first: int = -1) -> list[dict[str, Any]]:
        return [
            {"cell_id": f"CELL-{n}-1", "interval_start": opened + k * telemetry.INTERVAL}
            | {"traffic_ratio": ratio}
            for k, ratio in enumerate(ratios, start=first)
        ]

    evidence = pl.DataFrame(
        [
            *cell(1, 0.0, 0.0),  # down one interval before the first alarm
            *cell(2, 1.0, 0.0),
            *cell(3, 1.0, 0.7),  # only slower: a false battery alarm is not an outage
            *cell(4, 1.0, 0.0),
            *cell(5, 1.0, 1.0, 0.0),  # down only after the incident's last alarm
            *cell(6, 1.0, 0.0),
        ]
    )
    battery, gasp = PowerKind.ON_BATTERY, PowerKind.DYING_GASP
    rows = [
        sent("SITE-1", battery, -25),  # 24 before it went down, 25 before the incident opened
        sent("SITE-2", battery, -25),  # too long before
        sent("SITE-3", battery, -3),
        sent("SITE-4", battery, -3),
        sent("SITE-4", gasp, 0),  # its power did fail: the label knows
        sent("SITE-5", battery, -3),
        sent("SITE-6", gasp, -9),  # an earlier event's
        sent("SITE-6", battery, -3),
    ]
    inc = {"opened_at": opened, "updated_at": opened}
    assert queries.battery_only_sites(rows, inc, evidence, site_of) == ["SITE-1", "SITE-6"]


def test_the_latest_draft_leaves_agent_eval_runs_out() -> None:
    db = FakeDb({"FROM agent_runs": [{"run_id": 1}]})
    assert queries.latest_draft(db, "INC-x") == {"run_id": 1}
    [(query, params)] = db.asked
    assert params == ("INC-x", EVAL_OPERATOR) and "operator <> %s" in query
    assert queries.latest_draft(FakeDb({}), "INC-x") is None
