"""Hand-written feature frames for the classifier tests (never Milan data): one row per incident,
shaped like `classification.features.frame`."""

from __future__ import annotations

from typing import Any

import polars as pl

from classification import columns as col
from classification import model

# What a planted incident of each fault type shows: its root level and the report words a field
# engineer might use (SYNTHETIC); its own signature fits.
PLANTED = {
    "cell_outage": ("Cell", "one sector dark"),
    "site_power": ("Site", "whole mast down generator"),
    "backhaul": ("AggregationNode", "many towns slow link"),
    "congestion": ("Cell", "busy stadium slow"),
    "config_push": ("Site", "after maintenance window degraded"),
}


def row(key: str, fault: str | None = None, **values: Any) -> dict[str, Any]:
    """A feature row: all numeric features 0.0, no change, no report; with `fault`, its root
    level, signature match 1.0, words and (config_push) a change 10 min before; then `values`."""
    out: dict[str, Any] = {
        col.KEY: key,
        **dict.fromkeys(col.columns(), 0.0),
        col.MINUTES_SINCE_CHANGE: None,
        col.REPORT_TEXT: "",
        col.ROOT_LEVEL: "Cell",
        col.ROOT_SIGNATURE: None,
        col.CHANGE_SEEN: False,
    }
    if fault is not None:
        level, words = PLANTED[fault]
        out |= {
            col.ROOT_LEVEL: level,
            col.ROOT_SIGNATURE: fault,
            f"root_is_{level}": 1.0,
            col.match_column(fault): 1.0,
            col.REPORT_TEXT: words,
            col.N_REPORTS: 1.0,
        }
        if fault == "config_push":
            out |= {col.MINUTES_SINCE_CHANGE: 10.0, col.CHANGE_SEEN: True}
    return out | values


def frame(rows: list[dict[str, Any]]) -> pl.DataFrame:
    """`rows` with `features.frame`'s schema."""
    return pl.DataFrame(rows, schema=col.schema(), orient="row")


# Training like the training weeks: no congestion and no false incident.
TRAIN_TYPES = ("cell_outage", "site_power", "backhaul", "config_push")


def training(per_type: int = 5) -> tuple[pl.DataFrame, list[str]]:
    rows = [row(f"T-{f}-{i}", f) for f in TRAIN_TYPES for i in range(per_type)]
    return frame(rows), [f for f in TRAIN_TYPES for _ in range(per_type)]


PARAMS = model.Params(
    max_depth=3,
    n_rounds=30,
    learning_rate=0.3,
    min_child_weight=0.5,
    max_tfidf_terms=50,
    no_fault_below=0.5,
)


def fitted(params: model.Params = PARAMS) -> model.Classifier:
    """A classifier fitted on `training()` (seeded: deterministic)."""
    x, y = training()
    return model.Classifier.fit(x, y, params, seed=7)
