from __future__ import annotations

from dataclasses import dataclass
from typing import Any

import polars as pl

from common import telemetry
from console import queries
from correlation.rank import evidence_lookback
from streaming import features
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
