"""What the console reads (milestone 4, step 6): fixed queries, parameters only, as the
`readonly` role (step 9: the pages never hold the `console_writer` connection).

Incidents sit on a SYNTHETIC topology; on fault-injected replays their faults and field reports
are SYNTHETIC, and the MODELED KPIs (load, latency, drops) are modeled from load.
"""

from __future__ import annotations

from collections.abc import Mapping
from datetime import datetime, timedelta
from typing import Any

import polars as pl

from agent.service import EVAL_OPERATOR
from common.db import dict_rows
from common.power import PowerEvent, PowerKind
from common.telemetry import INTERVAL
from correlation import evidence
from correlation.config import load_settings
from correlation.rank import evidence_lookback, power_sent
from streaming import features

# Shown after an incident's last alarm, so the chart shows whether the cells recovered.
EVIDENCE_AFTER = timedelta(hours=1)
EVIDENCE_COLUMNS = ("traffic_ratio", "load_vs_baseline")  # charted, one line per cell


def runs(conn: Any) -> list[tuple[str, str]]:
    """(replay run, correlator version) pairs with incidents, the latest stored first. A run
    correlated again under a new version keeps the old version's incidents (the same alarms in
    other incidents), so the console shows one version's incidents at a time."""
    rows = dict_rows(
        conn,
        "SELECT replay_run_id, correlator_version FROM incidents "
        "GROUP BY replay_run_id, correlator_version ORDER BY max(stored_at) DESC",
    )
    return [(r["replay_run_id"], r["correlator_version"]) for r in rows]


def incidents(conn: Any, run: str, correlator: str) -> list[dict[str, Any]]:
    """The incidents correlator version `correlator` made of run `run`, in opening order:
    status, labels and root."""
    return dict_rows(
        conn,
        "SELECT incident_id, status, opened_at, cardinality(affected_cells) AS cells, "
        "fault_category, severity, owning_team, classifier_confidence, label_violations, "
        "root_node_id, root_node_level, human_decision_by, continues_incident_id FROM incidents "
        "WHERE replay_run_id = %s AND correlator_version = %s AND NOT withdrawn "
        "ORDER BY opened_at, incident_id",
        (run, correlator),
    )


def incident(conn: Any, incident_id: str) -> dict[str, Any] | None:
    """Every stored field of one incident; None if there is none, or it was withdrawn (merged into
    another by a later alarm)."""
    rows = dict_rows(
        conn, "SELECT * FROM incidents WHERE incident_id = %s AND NOT withdrawn", (incident_id,)
    )
    return rows[0] if rows else None


def continued_by(conn: Any, incident_id: str) -> list[dict[str, Any]]:
    """The incidents that took the later alarms of this one's cause after a human acted on it, in
    opening order."""
    return dict_rows(
        conn,
        "SELECT incident_id, status, root_node_id, updated_at, (SELECT count(*) FROM "
        "incident_alarms ia WHERE ia.incident_id = i.incident_id) AS alarms FROM incidents i "
        "WHERE continues_incident_id = %s AND NOT withdrawn ORDER BY opened_at, incident_id",
        (incident_id,),
    )


def alarms(conn: Any, incident_id: str) -> list[dict[str, Any]]:
    """The incident's alarms in time order (cell, interval, score, KPIs that fired)."""
    return dict_rows(
        conn,
        "SELECT a.cell_id, a.interval_start, a.score, a.kpis FROM incident_alarms ia "
        "JOIN alarms a USING (alarm_id) WHERE ia.incident_id = %s "
        "ORDER BY a.interval_start, a.cell_id",
        (incident_id,),
    )


def audit(conn: Any, incident_id: str) -> list[dict[str, Any]]:
    """The incident's human actions, oldest first."""
    return dict_rows(
        conn,
        "SELECT at, actor, action, from_status, to_status, details FROM incident_audit "
        "WHERE incident_id = %s ORDER BY at, event_id",
        (incident_id,),
    )


_POWER = (
    "SELECT event_id, site_id, sent_at, kind, description FROM power_events "
    "WHERE replay_run_id = %s AND sent_at BETWEEN %s AND %s AND site_id IN "
    "(SELECT parent_id FROM topology_nodes WHERE node_id = ANY(%s)) "
    "ORDER BY sent_at, event_id"
)


def power_events(conn: Any, inc: dict[str, Any]) -> list[dict[str, Any]]:
    """The SYNTHETIC dying gasps and battery alarms of the incident's sites over the evidence
    chart's range (`evidence_frame`) and the correlator's `battery_lookback` before it, in time
    order."""
    start, end = _evidence_range(inc)
    start -= load_settings().battery_lookback * INTERVAL
    asked = (inc["replay_run_id"], start, end, inc["affected_cells"])
    return dict_rows(conn, _POWER, asked)


def battery_only_sites(
    rows: list[dict[str, Any]],
    inc: dict[str, Any],
    evidence_rows: pl.DataFrame,
    site_of: Mapping[str, str],
) -> list[str]:
    """The sites that lost service in the incident's outage after a battery alarm and without a
    dying gasp, by the ranking's own test (`rank.power_sent`): perhaps a power loss, which the
    label does not say (milestone 15: false alarms before a link cut look the same). `rows`:
    `power_events`; `evidence_rows`: `evidence_frame`."""
    sent = power_sent(
        evidence_rows.filter(pl.col("interval_start") <= inc["updated_at"]),
        [PowerEvent(r["event_id"], r["site_id"], r["sent_at"], PowerKind(r["kind"])) for r in rows],
        opened_at=inc["opened_at"],
        site_of=site_of,
        battery_lookback=load_settings().battery_lookback,
    )
    return sorted(site for site, kinds in sent.items() if kinds == {PowerKind.ON_BATTERY})


def _evidence_range(inc: dict[str, Any]) -> tuple[datetime, datetime]:
    """From `evidence_lookback()` before the incident's first alarm to `EVIDENCE_AFTER` past
    its last: the evidence chart's range."""
    return inc["opened_at"] - evidence_lookback(), inc["updated_at"] + EVIDENCE_AFTER


def evidence_frame(conn: Any, inc: dict[str, Any], spec: features.Spec) -> pl.DataFrame:
    """The incident's own cells against the seasonal baseline (`correlation.evidence.frame`,
    the measure the root ranking uses; the ranking also reads the other cells under the
    aggregation node, and not past the last alarm) from `evidence_lookback()` before the first
    alarm to `EVIDENCE_AFTER` past the last: `cell_id`, `interval_start` and
    `EVIDENCE_COLUMNS`. `spec` is the incident's detector version's feature spec."""
    rows = evidence.telemetry_rows(
        conn, inc["replay_run_id"], inc["affected_cells"], *_evidence_range(inc)
    )
    frame = evidence.frame(rows, spec.reference, spec.config)
    return frame.select("cell_id", "interval_start", *EVIDENCE_COLUMNS).sort(
        "interval_start", "cell_id"
    )


def wide(frame: pl.DataFrame, column: str) -> pl.DataFrame:
    """One `evidence_frame` column with a column per cell, by interval (a chart's input)."""
    return frame.pivot(on="cell_id", index="interval_start", values=column).sort("interval_start")


_RUN_FIELDS = (
    "SELECT run_id, operator, model, status, answer, check_errors, failure_reason, "
    "llm_calls, tool_calls, tokens_in, tokens_out, started_at FROM agent_runs "
)
_DRAFT = _RUN_FIELDS + "WHERE incident_id = %s AND operator <> %s ORDER BY started_at DESC LIMIT 1"
_RUN = _RUN_FIELDS + "WHERE run_id = %s"
_TRACE = (
    "SELECT step, kind, model, outcome, tool, params, error, tokens_in, tokens_out, reasoning "
    "FROM agent_steps WHERE run_id = %s ORDER BY step"
)


def latest_draft(conn: Any, incident_id: str) -> dict[str, Any] | None:
    """The incident's latest agent run asked by an operator (M5), or None. Agent eval runs are
    left out: one may have seen an injected report (`evaluation.agent_eval`)."""
    rows = dict_rows(conn, _DRAFT, (incident_id, EVAL_OPERATOR))
    return rows[0] if rows else None


def draft(conn: Any, run_id: Any) -> dict[str, Any]:
    """One agent run, as `latest_draft` shows it (a reused draft: `agent.service.reusable`)."""
    return dict_rows(conn, _RUN, (run_id,))[0]


def trace(conn: Any, run_id: Any) -> list[dict[str, Any]]:
    """An agent run's steps (C6), in order."""
    return dict_rows(conn, _TRACE, (run_id,))
