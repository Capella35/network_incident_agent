"""Column names of the classifier's feature rows (`classification.features`) and of its labels
(`classification.model`), apart from both so that code reading them, the logged classifier
included, imports neither the correlator nor XGBoost (milestone 4, step 4)."""

from __future__ import annotations

import polars as pl

from common.domain import load_domain

KEY = "incident_id"
REPORT_TEXT = "report_text"
N_REPORTS = "n_reports"
MINUTES_SINCE_CHANGE = "minutes_since_change"
ROOT_LEVEL = "root_level"
ROOT_SIGNATURE = "root_signature"
CHANGE_SEEN = "change_seen"
GASP_SEEN = "gasp_seen"
_NUMERIC = (
    "n_alarms",
    "n_cells",
    "n_sites",
    "n_aggregation_nodes",
    "duration_intervals",
    "min_traffic_ratio",
    "median_traffic_ratio",
    "max_load_ratio",
    "max_load_vs_baseline",
    "onset_traffic_drop",
    "onset_load_rise",
    MINUTES_SINCE_CHANGE,
    CHANGE_SEEN,
    GASP_SEEN,
    N_REPORTS,
)


def levels() -> list[str]:
    """The levels a root candidate can have: the topology types, root first, then the transport
    type (milestone 10: a link or a pair of links)."""
    domain = load_domain()
    return [*(e.name for e in domain.topology_types()), domain.transport_type().name]


def match_column(fault: str) -> str:
    return f"match_{fault}"


def columns() -> list[str]:
    """The numeric feature columns, in a fixed order."""
    return [
        *_NUMERIC,
        *(f"root_is_{level}" for level in levels()),
        *(match_column(fault) for fault in load_domain().real_faults()),
    ]


def schema() -> dict[str, type[pl.DataType]]:
    """`features.frame`'s columns: `KEY`, `columns()` (the flags `CHANGE_SEEN` and `GASP_SEEN`
    among them, as 1.0 or 0.0), then the strings `REPORT_TEXT`, `ROOT_LEVEL`, `ROOT_SIGNATURE`
    (not features: for the constraint check and the baseline)."""
    return {
        KEY: pl.String,
        **dict.fromkeys(columns(), pl.Float64),
        **dict.fromkeys((REPORT_TEXT, ROOT_LEVEL, ROOT_SIGNATURE), pl.String),
    }


# The label columns `classification.model` writes.
CATEGORY = "fault_category"
SEVERITY = "severity"
TEAM = "owning_team"
CONFIDENCE = "confidence"
VIOLATIONS = "label_violations"
# Milestone 11, B-variant: the labeler an incident's label came from (`model.constraint_fallback`).
LABEL_SOURCE = "label_source"
FROM_CLASSIFIER = "classifier"
FROM_SIGNATURE = "signature_fallback"
