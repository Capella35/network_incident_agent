"""Evidence for root ranking: per cell and interval, how its KPIs compare with the seasonal
baseline fitted on training weeks (milestone 3, step 3; `streaming.baseline`).

Columns of `frame` (`COLUMNS`), one row per telemetry row:
- `traffic_ratio`: real traffic (the real KPIs whose bad direction is a drop) against its
  baseline on the raw scale, `(1 + sum of values) / (1 + sum of expected values)`, each expected
  value `exp(seasonal mean) - 1` of its log1p mean. 1 = as usual, near 0 = no traffic; the `1 +`
  keeps a quiet hour finite (at zero traffic the ratio is `1 / (1 + expected)`). Null in a
  data-gap row (gaps carry zero traffic, `common.telemetry`, and are not outages);
- `load_ratio`: the MODELED load itself (load / modeled capacity);
- `load_vs_baseline`: MODELED load against its seasonal baseline (`features.log_ratio`, > 1 iff
  above it). MODELED latency and drop rate are functions of load alone (`producer.kpi_model`),
  so "latency or drops above baseline" is judged as load above its baseline (`DECISIONS.md`
  2026-11-29, M3 Step 3).
The seasonal level shift is not applied: it barely moves the 5% outage threshold, but it does
move the at-baseline tests of `rank._overload` (recorded for Step 5).

Ranking an incident needs these rows for **every cell under its aggregation node** over
[opened_at, updated_at], and for a site's cells from its change events up to
`change_lead_max_intervals + slope_min_intervals` before opened_at (`rank`): the predicates
compare a cell with its siblings, a node's alarming share with all of it, and a degradation
with the change before it.
"""

from __future__ import annotations

import polars as pl

from common import telemetry
from common.domain import load_domain
from common.domain.loader import BadDirection, KpiSource
from streaming import features

COLUMNS = ("cell_id", "interval_start", "traffic_ratio", "load_ratio", "load_vs_baseline")
_RAW_LOAD, _RAW_TRAFFIC = "_raw_load", "_raw_traffic"


def traffic_kpis() -> list[str]:
    """The real traffic KPIs: what an outage takes away."""
    return [
        k.name
        for k in load_domain().kpis.values()
        if k.source is KpiSource.REAL and k.bad_direction is BadDirection.DROP
    ]


def frame(rows: pl.DataFrame, reference: features.Reference, cfg: features.Config) -> pl.DataFrame:
    """`COLUMNS` for `telemetry_for`-shaped `rows`, against `reference` (fitted with `cfg`).
    Raises `ValueError` if a KPI it needs is not on a log detection scale."""
    kpis = load_domain().kpis
    traffic, load = traffic_kpis(), cfg.load_curve.load
    for k in (*traffic, load):
        features.log_ratio(kpis[k], cfg)  # raises unless on a log scale (means are logs)
    means = reference.seasonal.select(*features.BUCKET, *[f"{k}_mean" for k in (*traffic, load)])
    raw = telemetry.add_real_kpis(rows).with_columns(
        pl.sum_horizontal(traffic).alias(_RAW_TRAFFIC), pl.col(load).alias(_RAW_LOAD)
    )
    # `+`, not sum_horizontal: a cell without a baseline must give null, not 1 + its traffic.
    expected = sum((pl.col(f"{k}_mean").exp() - 1 for k in traffic), pl.lit(0.0))
    scaled = features.with_kpis_and_bucket(raw, cfg).join(means, on=features.BUCKET, how="left")
    return scaled.select(
        "cell_id",
        "interval_start",
        pl.when(pl.col("data_gap"))
        .then(None)
        .otherwise((1 + pl.col(_RAW_TRAFFIC)) / (1 + expected))
        .alias("traffic_ratio"),
        pl.col(_RAW_LOAD).alias("load_ratio"),
        features.log_ratio(kpis[load], cfg).exp().alias("load_vs_baseline"),
    )
