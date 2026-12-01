from __future__ import annotations

import math

import polars as pl
import pytest

from common import telemetry
from correlation.evidence import COLUMNS, frame, telemetry_rows, traffic_kpis
from streaming import features
from tests.factories import flat_baseline, telemetry_frame

MEAN = 1.5  # every KPI's seasonal mean on its detection scale


def test_ratios_against_the_seasonal_baseline() -> None:
    rows = telemetry_frame(n_cells=2, n_intervals=3, gaps=[1])
    cfg = features.load_config()
    got = frame(rows, flat_baseline(rows["cell_id"].unique(), mean=MEAN), cfg)
    assert tuple(got.columns) == COLUMNS
    raw = telemetry.add_real_kpis(rows).sort("cell_id", "interval_start")
    got = got.sort("cell_id", "interval_start")
    expected = len(traffic_kpis()) * math.expm1(MEAN)  # raw-scale expectation, summed
    for row, want in zip(got.iter_rows(named=True), raw.iter_rows(named=True), strict=True):
        if want["data_gap"]:  # zero traffic and no MODELED values: not evidence of anything
            assert (row["traffic_ratio"], row["load_ratio"], row["load_vs_baseline"]) == (
                None,
                None,
                None,
            )
            continue
        total = sum(want[k] for k in traffic_kpis())
        assert row["traffic_ratio"] == pytest.approx((1 + total) / (1 + expected))
        load = want[cfg.load_curve.load]
        assert row["load_ratio"] == pytest.approx(load)
        assert row["load_vs_baseline"] == pytest.approx(math.exp(math.log1p(load) - MEAN))


def test_zero_traffic_is_below_the_outage_threshold_at_usual_baselines() -> None:
    """With baselines of internet ~100, voice ~10, sms ~5, an outage reads ~0.009: a log1p
    ratio averaged over the KPIs would read ~0.053 and miss the 5% threshold."""
    rows = telemetry_frame(n_cells=1, n_intervals=1).with_columns(
        *[pl.lit(0.0).alias(f) for f in telemetry.TRAFFIC_FIELDS]
    )
    ref = flat_baseline(rows["cell_id"].unique())
    means = {"traffic_internet": 100.0, "traffic_voice": 10.0, "traffic_sms": 5.0}
    ref = features.Reference(
        ref.seasonal.with_columns(
            *[pl.lit(math.log1p(v)).alias(f"{k}_mean") for k, v in means.items()]
        ),
        ref.load_curve,
    )
    (ratio,) = frame(rows, ref, features.load_config())["traffic_ratio"]
    assert ratio == pytest.approx(1 / 116) and ratio < 0.05


def test_a_cell_without_a_baseline_gets_null_ratios() -> None:
    rows = telemetry_frame(n_cells=1, n_intervals=2)
    got = frame(rows, flat_baseline(["CELL-9-9"]), features.load_config())
    assert got["traffic_ratio"].null_count() == got.height
    assert got.filter(pl.col("load_ratio").is_null()).height == 0  # the load itself is known


def test_traffic_kpis_are_the_real_ones() -> None:
    assert traffic_kpis() == ["traffic_internet", "traffic_voice", "traffic_sms"]


class _Conn:
    """Answers the telemetry query with no rows and records its parameters."""

    params: tuple[object, ...] = ()

    def execute(self, _query: object, params: tuple[object, ...]) -> _Conn:
        self.params = params
        return self

    def fetchall(self) -> list[tuple[object, ...]]:
        return []


def test_telemetry_rows_of_an_empty_window_keep_their_types() -> None:
    conn = _Conn()
    start, end = (
        telemetry_frame()["interval_start"].min(),
        telemetry_frame()["interval_start"].max(),
    )
    rows = telemetry_rows(conn, "run-1", ("CELL-1-1",), start, end)
    assert conn.params == ("run-1", ["CELL-1-1"], start, end)
    assert rows.height == 0
    assert dict(rows.schema) == telemetry.ROW_SCHEMA  # MODELED columns stay Float64, not Null
