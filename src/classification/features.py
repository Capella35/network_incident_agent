"""Incident features for the fault classifier (milestone 4, step 3; specs/05-classification.md).

One row per incident, from what the system sees at inference: the correlator's incident and
ranking, the evidence it ranked on (real traffic and MODELED load against the seasonal
baseline, `correlation.evidence`), the change log and the field reports (both SYNTHETIC).
Never ground truth (Rule 6): the label is joined in `src/evaluation/`, for training only.

Evidence is read only inside `rank.evidence_window`, the rows the streaming correlator holds
when it ranks an incident, so streamed and offline features agree. Columns (named in
`classification.columns`: `columns()`, `schema()`):
- blast radius: `n_alarms`, `n_cells`, `n_sites`, `n_aggregation_nodes` (the incident's sites'
  own aggregation nodes: grouped over the transport segment, milestone 10, one incident can
  span several), `duration_intervals`;
- `root_is_<level>`: 1.0 for the top candidate's level (a topology type, or the transport type
  for a link or a pair of links), else 0.0;
- `match_<fault type>`: the best match of that fault type's signature over all candidates, in
  [0, 1]; 0.0 where it applies to no candidate's level;
- KPI deltas over the incident's cells and span: `min_traffic_ratio`, `median_traffic_ratio`,
  `max_load_ratio`, `max_load_vs_baseline`;
- onset shape: `onset_traffic_drop` and `onset_load_rise`, the mean at the first alarm's
  interval against the mean over `rank.onset_lookback()` before it (sudden faults jump, gradual
  ones were already moving);
- `minutes_since_change`: from the last change event on the incident's sites that the
  degradation-after-change signature accepts (a decline follows it, within the evidence
  lookback, at or before the first alarm: `rank.changes_with_decline`); null if none. A harmless
  change (the injector's decoys) does not count, however close (DECISIONS.md 2026-11-30);
- `change_seen` (milestone 11, D-lite): 1.0 if any change on the incident's sites within the
  evidence lookback, at or before its first alarm, followed by a decline or not (what the
  `config_push` constraint asks for; also read by the constraint check), else 0.0;
- `gasp_seen` (milestone 11, A): 1.0 if a site of the incident sent a SYNTHETIC dying gasp as
  it lost service (`rank.outage_power`), else 0.0. A battery alarm does not count (milestone 15:
  it mislabeled too many link cuts); the console shows it;
- `n_reports`, `report_text`: the field reports attached by place and time
  (`common.reports.reports_for`), texts joined in time order; TF-IDF is fitted in training.
Not features, kept for the label's constraint check and the signature-only baseline (step 4):
`root_level` and `root_signature`, the top candidate's level and best-matching signature (null
if none matches).
Statistics leave out data-gap rows (null traffic ratio), and are null when none is left.
"""

from __future__ import annotations

from collections.abc import Sequence
from typing import Any

import polars as pl

from classification.columns import (
    CHANGE_SEEN,
    GASP_SEEN,
    KEY,
    MINUTES_SINCE_CHANGE,
    N_REPORTS,
    REPORT_TEXT,
    ROOT_LEVEL,
    ROOT_SIGNATURE,
    levels,
    match_column,
    schema,
)
from common.domain import load_domain
from common.power import PowerKind
from common.reports import FieldReport, reports_for
from common.telemetry import INTERVAL
from correlation.pipeline import Correlated
from correlation.rank import (
    EvidenceWindow,
    Inputs,
    changes_with_decline,
    evidence_window,
    onset_lookback,
    outage_power,
)

# Bump when a feature's meaning changes, so classifiers scored on other features are never
# compared (`models.classify`). 2 (2026-11-30): `minutes_since_change` counts only a change
# followed by a decline; the onset shape keeps its span (`rank.onset_lookback`) while the
# evidence lookback grew. 3 (2026-12-24, milestone 10): `n_aggregation_nodes` and
# `root_is_Link` added. 4 (2026-12-25, milestone 11): `change_seen` and `gasp_seen` are features.
REVISION = 4


def incident_features(
    c: Correlated, inputs: Inputs, reports: Sequence[FieldReport]
) -> dict[str, Any]:
    """`c`'s feature row (module docstring), keyed by `KEY`."""
    incident = c.incident
    site_of = inputs.index.cell_sites()
    sites = sorted({site_of[cell] for cell in incident.affected_cells})
    attached = reports_for(reports, sites, incident.opened_at, incident.updated_at)
    window = evidence_window(incident, inputs.index)
    sent = outage_power(incident, inputs)
    return {
        KEY: incident.incident_id,
        "n_alarms": len(incident.alarm_ids),
        "n_cells": len(incident.affected_cells),
        "n_sites": len(sites),
        "n_aggregation_nodes": len(incident.aggregation_nodes),
        "duration_intervals": (incident.updated_at - incident.opened_at) // INTERVAL + 1,
        **_kpi_deltas(c, inputs, window),
        MINUTES_SINCE_CHANGE: _minutes_since_change(c, inputs),
        CHANGE_SEEN: float(_change_seen(inputs, sites, window)),
        GASP_SEEN: float(any(PowerKind.DYING_GASP in sent.get(s, ()) for s in sites)),
        N_REPORTS: len(attached),
        REPORT_TEXT: "\n".join(r.text for r in attached),
        **{f"root_is_{level}": float(c.ranking.root.level == level) for level in levels()},
        **_matches(c),
        ROOT_LEVEL: c.ranking.root.level,
        ROOT_SIGNATURE: c.ranking.root.signature,
    }


def frame(
    correlated: Sequence[Correlated], inputs: Inputs, reports: Sequence[FieldReport]
) -> pl.DataFrame:
    """One feature row per incident, with `columns.schema()`."""
    return to_frame([incident_features(c, inputs, reports) for c in correlated])


def to_frame(rows: Sequence[dict[str, Any]]) -> pl.DataFrame:
    """`incident_features` rows as a frame with `columns.schema()` (each row may come with its
    own inputs: the streaming correlator's evidence is per incident)."""
    return pl.DataFrame(rows, schema=schema(), orient="row")


def _matches(c: Correlated) -> dict[str, float]:
    best = dict.fromkeys(load_domain().real_faults(), 0.0)
    for candidate in c.ranking.candidates:
        for fault, match in candidate.matches:
            best[fault] = max(best[fault], match)
    return {match_column(fault): match for fault, match in best.items()}


def _kpi_deltas(c: Correlated, inputs: Inputs, window: EvidenceWindow) -> dict[str, Any]:
    at = pl.col("interval_start")
    span, onset = at >= window.span_start, at == window.span_start
    before = at.is_between(window.span_start - onset_lookback(), window.span_start, closed="left")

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


def _minutes_since_change(c: Correlated, inputs: Inputs) -> float | None:
    if changes := changes_with_decline(c.incident, inputs):
        latest = max(e.applied_at for e in changes)
        return (c.incident.opened_at - latest).total_seconds() / 60
    return None


def _change_seen(inputs: Inputs, sites: Sequence[str], window: EvidenceWindow) -> bool:
    """A change on the incident's sites within the evidence lookback, at or before its first
    alarm, followed by a decline or not: what the `config_push` constraint asks for."""
    return any(
        e.site_id in sites and window.start <= e.applied_at <= window.span_start
        for e in inputs.changes
    )
