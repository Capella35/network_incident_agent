"""Incident features for the fault classifier (milestone 4, step 3; specs/05-classification.md).

One row per incident, from what the system sees at inference: the correlator's incident and
ranking, the evidence it ranked on (real traffic and MODELED load against the seasonal
baseline, `correlation.evidence`), the change log and the field reports (both SYNTHETIC).
Never ground truth (Rule 6): the label is joined in `src/evaluation/`, for training only.

Evidence is read only inside `rank.evidence_window`, the rows the streaming correlator holds
when it ranks an incident, so streamed and offline features agree. Columns (`columns()`):
- blast radius: `n_alarms`, `n_cells`, `n_sites`, `duration_intervals` (no aggregation-node
  count: an incident is grouped under one aggregation node, so it would always be 1);
- `root_is_<level>`: 1.0 for the top candidate's topology level, else 0.0;
- `match_<fault type>`: the best match of that fault type's signature over all candidates, in
  [0, 1]; 0.0 where it applies to no candidate's level;
- KPI deltas over the incident's cells and span: `min_traffic_ratio`, `median_traffic_ratio`,
  `max_load_ratio`, `max_load_vs_baseline`;
- onset shape: `onset_traffic_drop` and `onset_load_rise`, the mean at the first alarm's
  interval against the mean over the lookback before it (sudden faults jump, gradual ones
  were already moving);
- `minutes_since_change`: from the last change event on the incident's sites within the
  evidence window's lookback, at or before its first alarm; null if none (a change further
  back is outside what streaming holds, like the rows);
- `n_reports`, `report_text`: the field reports attached by place and time
  (`common.reports.reports_for`), texts joined in time order; TF-IDF is fitted in training.
Statistics leave out data-gap rows (null traffic ratio), and are null when none is left.
"""

from __future__ import annotations

from collections.abc import Sequence
from typing import Any

import polars as pl

from common.domain import load_domain
from common.reports import FieldReport, reports_for
from common.telemetry import INTERVAL
from correlation.pipeline import Correlated
from correlation.rank import EvidenceWindow, Inputs, evidence_window

KEY = "incident_id"
REPORT_TEXT = "report_text"
N_REPORTS = "n_reports"
_NUMERIC = (
    "n_alarms",
    "n_cells",
    "n_sites",
    "duration_intervals",
    "min_traffic_ratio",
    "median_traffic_ratio",
    "max_load_ratio",
    "max_load_vs_baseline",
    "onset_traffic_drop",
    "onset_load_rise",
    "minutes_since_change",
    N_REPORTS,
)


def _levels() -> list[str]:
    return [e.name for e in load_domain().topology_types()]


def columns() -> list[str]:
    """The feature columns, in a fixed order (without `KEY` and `REPORT_TEXT`)."""
    return [
        *_NUMERIC,
        *(f"root_is_{level}" for level in _levels()),
        *(f"match_{fault}" for fault in load_domain().real_faults()),
    ]


def incident_features(
    c: Correlated, inputs: Inputs, reports: Sequence[FieldReport]
) -> dict[str, Any]:
    """`c`'s feature row (module docstring), keyed by `KEY`."""
    incident = c.incident
    site_of = inputs.index.cell_sites()
    sites = sorted({site_of[cell] for cell in incident.affected_cells})
    attached = reports_for(reports, sites, incident.opened_at, incident.updated_at)
    window = evidence_window(incident, inputs.index)
    return {
        KEY: incident.incident_id,
        "n_alarms": len(incident.alarm_ids),
        "n_cells": len(incident.affected_cells),
        "n_sites": len(sites),
        "duration_intervals": (incident.updated_at - incident.opened_at) // INTERVAL + 1,
        **_kpi_deltas(c, inputs, window),
        "minutes_since_change": _minutes_since_change(inputs, sites, window),
        N_REPORTS: len(attached),
        REPORT_TEXT: "\n".join(r.text for r in attached),
        **{f"root_is_{level}": float(c.ranking.root.level == level) for level in _levels()},
        **_matches(c),
    }


def frame(
    correlated: Sequence[Correlated], inputs: Inputs, reports: Sequence[FieldReport]
) -> pl.DataFrame:
    """One feature row per incident, columns `KEY`, `columns()`, `REPORT_TEXT`."""
    schema = {
        KEY: pl.String,
        **dict.fromkeys(columns(), pl.Float64),
        REPORT_TEXT: pl.String,
    }
    rows = [incident_features(c, inputs, reports) for c in correlated]
    return pl.DataFrame(rows, schema=schema, orient="row")


def _matches(c: Correlated) -> dict[str, float]:
    best = dict.fromkeys(load_domain().real_faults(), 0.0)
    for candidate in c.ranking.candidates:
        for fault, match in candidate.matches:
            best[fault] = max(best[fault], match)
    return {f"match_{fault}": match for fault, match in best.items()}


def _kpi_deltas(c: Correlated, inputs: Inputs, window: EvidenceWindow) -> dict[str, Any]:
    at = pl.col("interval_start")
    span, before, onset = at >= window.span_start, at < window.span_start, at == window.span_start

    def kpi(column: str, where: pl.Expr) -> pl.Expr:
        return pl.col(column).filter(where, pl.col("traffic_ratio").is_not_null())  # no gaps

    # A fixed row order, as `rank` keeps: a mean adds floats in row order, and offline and
    # streaming rows arrive in different orders (exact label parity, Step 5).
    rows = inputs.evidence.filter(
        pl.col("cell_id").is_in(c.incident.affected_cells), at.is_between(window.start, window.end)
    ).sort("interval_start", "cell_id")
    return rows.select(
        min_traffic_ratio=kpi("traffic_ratio", span).min(),
        median_traffic_ratio=kpi("traffic_ratio", span).median(),
        max_load_ratio=kpi("load_ratio", span).max(),
        max_load_vs_baseline=kpi("load_vs_baseline", span).max(),
        # A mean over no non-null value is null, and so is the difference.
        onset_traffic_drop=kpi("traffic_ratio", before).mean() - kpi("traffic_ratio", onset).mean(),
        onset_load_rise=kpi("load_vs_baseline", onset).mean()
        - kpi("load_vs_baseline", before).mean(),
    ).row(0, named=True)


def _minutes_since_change(
    inputs: Inputs, sites: Sequence[str], window: EvidenceWindow
) -> float | None:
    opened, start = window.span_start, window.start
    before = [
        e.applied_at
        for e in inputs.changes
        if e.site_id in sites and start <= e.applied_at <= opened
    ]
    return (opened - max(before)).total_seconds() / 60 if before else None
