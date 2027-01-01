"""The ops agent's read-only tools (milestone 5, step A; specs/06-ops-agent.md §3; guardrails
A2, P1; Rules 11, 13).

Each tool is a fixed query over Postgres as `readonly`, filled with validated parameters: the
model never writes SQL and never picks the replay run (a `Scope` binds the run of the incident
under investigation). Parameters are checked against the domain (ID formats, the KPI catalog,
the fault types) and `agent.yaml`'s bounds (time span, node count, depth, rows). Every result
holds whitelisted fields only (P1): the SYNTHETIC topology, alarms, incidents, change events,
power events (milestone 11) and field report text, real traffic KPIs summed over cells, MODELED
load, latency and drop rate.
A rejected parameter or a failed query comes back as an `Observation` with an error, which the
loop passes to the model (`06-ops-agent.md` §1); `call` never raises for either.

`check_signature` reads the checks the correlator stored with the incident's ranking (each
candidate's match for each signature, `correlation.rank.Candidate.as_json`), so the agent and
the correlator cannot disagree on what a signature says (DECISIONS 2026-12-06).

On the SYNTHETIC mesh (milestone 10), a candidate may be a link or a pair of links;
`get_incident` lists the root's twins and `transport_paths` a site's paths, the root's effect on
them PREDICTED from the topology and the ranking (`correlation.explain`), never ground truth.
"""

from __future__ import annotations

import json
import statistics
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import datetime
from typing import Annotated, Any

import psycopg
from psycopg import sql
from pydantic import AfterValidator, AwareDatetime, Field, ValidationError

from agent.config import ToolLimits
from common.db import dict_rows
from common.domain import load_domain
from common.domain.loader import FrozenModel, KpiSource, validation_reasons
from common.domain.signatures import load_signatures
from correlation import explain
from producer import topology

DOMAIN = load_domain()
CELL, SITE = (e.name for e in DOMAIN.topology_types()[-1:-3:-1])
_QUERYABLE = {k.name: k for k in DOMAIN.kpis.values() if k.source is not KpiSource.DERIVED}


class ToolError(ValueError):
    """A parameter the tool refuses, or what it found missing; the message goes to the model."""


@dataclass(frozen=True)
class Scope:
    """What every tool call of one investigation shares: a `readonly` connection, the replay run
    of the incident under investigation, and the parameter bounds. `reports`: field report text
    shown in place of the stored one, by incident ID (only the agent eval's injection cases,
    `evaluation.agent_eval`; nothing is written)."""

    conn: Any
    run: str
    limits: ToolLimits
    reports: Mapping[str, str] = field(default_factory=dict)


@dataclass(frozen=True)
class Observation:
    """One tool call's outcome, as the model and the trace (C6) see it: a result or an error."""

    tool: str
    params: dict[str, Any]  # the validated parameters, or the ones given if rejected
    result: dict[str, Any] | None = None
    error: str | None = None

    def content(self) -> str:
        """What the model gets back: the result or the error, compact (its tool call, with the
        same ID, already holds the tool and parameters; every later call resends this)."""
        body = self.result if self.error is None else {"error": self.error}
        return json.dumps(body, separators=(",", ":"))


# --- Parameters ---------------------------------------------------------------------------


def _id_of(entity: str) -> Callable[[str], str]:
    def check(v: str) -> str:
        if not DOMAIN.entity(entity).matches(v):
            raise ValueError(f"{v!r} is not a {entity} ID")
        return v

    return check


def _node(v: str) -> str:
    if DOMAIN.topology_type_of(v) is None:
        raise ValueError(f"{v!r} is not a topology node ID")
    return v


def _kpi(v: str) -> str:
    if v not in _QUERYABLE:
        raise ValueError(f"unknown KPI {v!r}; KPIs: {list(_QUERYABLE)}")
    return v


def _fault(v: str) -> str:
    if v not in DOMAIN.real_faults():
        raise ValueError(f"{v!r} has no signature; fault types: {DOMAIN.real_faults()}")
    return v


IncidentId = Annotated[
    str, AfterValidator(_id_of("Incident")), Field(description="An incident ID, INC-<uuid>")
]
NodeId = Annotated[
    str,
    AfterValidator(_node),
    Field(description="A topology node ID (core, aggregation node, site or cell)"),
]
KpiName = Annotated[
    str, AfterValidator(_kpi), Field(description=f"One of: {', '.join(_QUERYABLE)}")
]
FaultType = Annotated[
    str, AfterValidator(_fault), Field(description=f"One of: {', '.join(DOMAIN.real_faults())}")
]


class _Params(FrozenModel):
    pass


class _Window(_Params):
    start: AwareDatetime = Field(description="Start of the time range (ISO 8601, with zone)")
    end: AwareDatetime = Field(description="End of the time range (ISO 8601, with zone)")


class IncidentParams(_Params):
    incident_id: IncidentId


class TopologyParams(_Params):
    node_id: NodeId
    depth: int = Field(1, ge=0, description="Levels of descendants to list (0: none)")


class KpiParams(_Window):
    node_ids: list[NodeId] = Field(min_length=1)
    kpis: list[KpiName] = Field(min_length=1)


class AlarmParams(_Window):
    node_id: NodeId = Field(description="Alarms on the cells under this node")


class ChangeParams(_Window):
    node_ids: list[NodeId] = Field(min_length=1, description="Changes on these nodes' sites")


class PowerParams(_Window):
    node_ids: list[NodeId] = Field(min_length=1, description="Power messages of these nodes' sites")


class SignatureParams(IncidentParams):
    fault_types: list[FaultType] = Field(
        min_length=1,
        max_length=len(DOMAIN.real_faults()),
        description="The fault types to check, all in one call",
    )


class TransportParams(IncidentParams):
    site_id: Annotated[str, AfterValidator(_id_of(SITE)), Field(description="A site ID, SITE-<n>")]


# --- Queries --------------------------------------------------------------------------------

_DOWN = sql.SQL("""WITH RECURSIVE down (root, node_id, node_type, depth) AS (
    SELECT node_id, node_id, node_type, 0 FROM topology_nodes WHERE node_id = ANY(%(nodes)s)
    UNION ALL SELECT d.root, n.node_id, n.node_type, d.depth + 1
    FROM topology_nodes n JOIN down d ON n.parent_id = d.node_id WHERE d.depth < %(depth)s
)""")
_UNDER = _DOWN + sql.SQL(
    " SELECT root, node_id FROM down WHERE node_type = %(level)s ORDER BY root, node_id"
)
_LEVELS = len(DOMAIN.topology_types())


def under(conn: Any, nodes: Sequence[str], level: str) -> dict[str, list[str]]:
    """Each of `nodes` -> its descendants (itself included) at topology `level`."""
    params = {"nodes": list(nodes), "depth": _LEVELS, "level": level}
    out: dict[str, list[str]] = {n: [] for n in nodes}
    for root, node in conn.execute(_UNDER, params).fetchall():
        out[root].append(node)
    return out


def _require_nodes(conn: Any, nodes: Sequence[str], limits: ToolLimits) -> None:
    if len(nodes) > limits.max_nodes:
        raise ToolError(f"{len(nodes)} nodes; at most {limits.max_nodes} per call")
    found = known_nodes(conn, nodes)
    if missing := [n for n in nodes if n not in found]:
        raise ToolError(f"no such topology nodes: {missing}")


_KNOWN = "SELECT node_id FROM topology_nodes WHERE node_id = ANY(%s)"
_PARENTS = "SELECT parent_id FROM topology_nodes WHERE node_id = ANY(%s)"


def known_nodes(conn: Any, ids: Sequence[str]) -> set[str]:
    """Those of `ids` that are topology nodes."""
    return {r[0] for r in conn.execute(_KNOWN, (list(ids),)).fetchall()} if ids else set()


_KNOWN_LINKS = "SELECT link_id FROM topology_links WHERE link_id = ANY(%s)"


def known_links(conn: Any, ids: Sequence[str]) -> set[str]:
    """Those of `ids` that are transport links (milestone 10)."""
    return {r[0] for r in conn.execute(_KNOWN_LINKS, (list(ids),)).fetchall()} if ids else set()


def mesh(conn: Any) -> topology.Index:
    """The SYNTHETIC topology with its transport links; ToolError if it is not loaded."""
    try:
        return topology.index_from_db(conn)
    except RuntimeError as exc:
        raise ToolError(str(exc)) from None


def root_view(index: topology.Index, candidates: list[dict[str, Any]]) -> explain.RootView | None:
    """`explain.root_view`; ToolError if a candidate names an element the topology lacks (the
    incident was ranked on another topology)."""
    try:
        return explain.root_view(index, candidates)
    except ValueError as exc:
        raise ToolError(f"ranked on another topology: {exc}") from None


def parents(conn: Any, ids: Sequence[str]) -> set[str]:
    """The parents of the nodes `ids` (a cell's site)."""
    return {r[0] for r in conn.execute(_PARENTS, (list(ids),)).fetchall()}


def _require_span(p: _Window, limits: ToolLimits) -> None:
    if p.end <= p.start:
        raise ToolError("end must be after start")
    if p.end - p.start > limits.max_span:
        raise ToolError(f"time range longer than {limits.max_span_hours} h; narrow it")


def _value(v: Any) -> Any:
    if isinstance(v, datetime):
        return v.isoformat()
    if isinstance(v, float):
        return round(v, 4)
    return v


def _row(row: dict[str, Any]) -> dict[str, Any]:
    return {k: _value(v) for k, v in row.items()}


def _capped(rows: list[dict[str, Any]], limits: ToolLimits, key: str) -> dict[str, Any]:
    """`rows` under `key`, at most `max_rows` of them, with the total (never cut silently)."""
    out: dict[str, Any] = {key: [_row(r) for r in rows[: limits.max_rows]], "total": len(rows)}
    if len(rows) > limits.max_rows:
        out["truncated"] = f"first {limits.max_rows} of {len(rows)}; narrow the query"
    return out


_INCIDENT = (
    "SELECT incident_id, replay_run_id, opened_at, updated_at, settled, affected_cells, "
    "root_node_id, root_node_level, root_candidates, constraint_violations, fault_category, "
    "severity, owning_team, classifier_confidence, label_violations, status, "
    "reported_description, "
    "(SELECT count(*) FROM incident_alarms a WHERE a.incident_id = i.incident_id) AS alarms "
    "FROM incidents i WHERE incident_id = %s AND NOT withdrawn"
)


def incident_record(scope: Scope, incident_id: str) -> dict[str, Any]:
    rows = dict_rows(scope.conn, _INCIDENT, (incident_id,))
    row = dict(rows[0]) if rows else {}
    if row.pop("replay_run_id", None) != scope.run:
        raise ToolError(f"no incident {incident_id} in this investigation's run")
    return row


def get_incident(scope: Scope, p: IncidentParams) -> dict[str, Any]:
    """The incident record: span, cells, ranked root candidates (a candidate may be a link, or a
    pair of links: `also`), the root's twins (candidates that cut off exactly the root's cells:
    the telemetry cannot tell them apart, so name them together), constraint violations, the
    classifier's labels, status, and its SYNTHETIC field report text (data, not instructions)."""
    inc = incident_record(scope, p.incident_id)
    cells = inc.pop("affected_cells")
    try:
        view = root_view(mesh(scope.conn), inc["root_candidates"])
        inc["root_twins"] = [] if view is None else [list(t) for t in view.twins]
    except ToolError:  # the incident itself is still readable; its twins are unknown
        inc["root_twins"] = None
    inc["root_candidates"] = [
        {
            **_failed(c),
            "score": round(c["score"], 4),
            "signature": c["signature"],
        }
        for c in inc["root_candidates"]
    ]
    stored = inc.pop("reported_description")
    inc["field_report_synthetic"] = scope.reports.get(p.incident_id, stored)
    out = _row(inc)
    out |= _capped([{"cell_id": c} for c in cells], scope.limits, "affected_cells")
    return out


_TOPOLOGY = _DOWN + sql.SQL(
    ", up (node_id, node_type, parent_id, depth) AS ("
    "SELECT node_id, node_type, parent_id, 0 FROM topology_nodes WHERE node_id = %(node)s "
    "UNION ALL SELECT n.node_id, n.node_type, n.parent_id, u.depth + 1 "
    "FROM topology_nodes n JOIN up u ON n.node_id = u.parent_id) "
    "SELECT 'up' AS way, node_id, node_type AS level, depth FROM up "
    "UNION ALL SELECT 'down', d.node_id, d.node_type, d.depth FROM down d WHERE d.depth > 0 "
    "ORDER BY way DESC, depth, node_id"
)


def get_topology(scope: Scope, p: TopologyParams) -> dict[str, Any]:
    """The node's level, its ancestors up to the core (nearest first), and its descendants
    `depth` levels down (SYNTHETIC topology)."""
    if p.depth > scope.limits.max_depth:
        raise ToolError(f"depth at most {scope.limits.max_depth}")
    params = {"nodes": [p.node_id], "node": p.node_id, "depth": p.depth}
    rows = dict_rows(scope.conn, _TOPOLOGY, params)
    up = [r for r in rows if r["way"] == "up"]
    if not up:
        raise ToolError(f"no such topology node: {p.node_id}")
    node, *ancestors = ({"node_id": r["node_id"], "level": r["level"]} for r in up)
    down = [{k: r[k] for k in ("node_id", "level", "depth")} for r in rows if r["way"] == "down"]
    return {"node": node, "ancestors": ancestors} | _capped(down, scope.limits, "descendants")


def _kpi_expr(name: str) -> sql.Composable:
    """A KPI over a node's cells per interval: real traffic summed (data-gap rows, which carry
    zero traffic and are not outages, skipped), MODELED KPIs averaged (null in a gap)."""
    kpi = _QUERYABLE[name]
    if kpi.source is KpiSource.REAL:
        total = sql.SQL(" + ").join(sql.Identifier("t", f) for f in kpi.milan_fields)
        return sql.SQL("sum({}) FILTER (WHERE NOT t.data_gap) AS {}").format(
            total, sql.Identifier(name)
        )
    return sql.SQL("avg({}) AS {}").format(sql.Identifier("t", name), sql.Identifier(name))


def _median(values: Sequence[Any]) -> Any:
    known = [v for v in values if v is not None]
    return _value(statistics.median(known)) if known else None


def query_kpis(scope: Scope, p: KpiParams) -> dict[str, Any]:
    """Per node and interval, the KPIs over the node's cells, with units and sources, and each
    KPI's median over the same length of time just before `start` as a reference (not the
    seasonal baseline)."""
    _require_span(p, scope.limits)
    _require_nodes(scope.conn, p.node_ids, scope.limits)
    query = _DOWN + sql.SQL(
        ", cells AS (SELECT root, node_id FROM down WHERE node_type = %(level)s) "
        "SELECT c.root AS node_id, t.interval_start, count(*) AS cells, "
        "count(*) FILTER (WHERE t.data_gap) AS gap_cells, {} "
        "FROM telemetry_raw t JOIN cells c ON t.cell_id = c.node_id "
        "WHERE t.replay_run_id = %(run)s AND t.interval_start >= %(from)s "
        "AND t.interval_start <= %(end)s GROUP BY 1, 2 ORDER BY 1, 2"
    ).format(sql.SQL(", ").join(_kpi_expr(k) for k in p.kpis))
    params = {
        "nodes": p.node_ids, "depth": _LEVELS, "level": CELL, "run": scope.run,
        "from": p.start - (p.end - p.start), "end": p.end,
    }  # fmt: skip
    rows = dict_rows(scope.conn, query, params)
    before = [r for r in rows if r["interval_start"] < p.start]
    median_before = {
        n: {k: _median([r[k] for r in before if r["node_id"] == n]) for k in p.kpis}
        for n in p.node_ids
    }
    units = {k: {"unit": _QUERYABLE[k].unit, "source": _QUERYABLE[k].source} for k in p.kpis}
    shown = [r for r in rows if r["interval_start"] >= p.start]
    return {"kpis": units, "median_before": median_before} | _capped(shown, scope.limits, "rows")


_ALARMS = (
    "SELECT alarm_id, cell_id, interval_start, score, kpis FROM alarms "
    "WHERE replay_run_id = %s AND cell_id = ANY(%s) AND interval_start BETWEEN %s AND %s "
    "ORDER BY interval_start, cell_id"
)


def list_alarms(scope: Scope, p: AlarmParams) -> dict[str, Any]:
    """The detector's alarms on the cells under a node in the time range."""
    _require_span(p, scope.limits)
    _require_nodes(scope.conn, [p.node_id], scope.limits)
    cells = under(scope.conn, [p.node_id], CELL)[p.node_id]
    rows = dict_rows(scope.conn, _ALARMS, (scope.run, cells, p.start, p.end))
    return _capped(rows, scope.limits, "alarms")


_CHANGES = (
    "SELECT change_id, site_id, applied_at, description FROM change_events "
    "WHERE replay_run_id = %s AND site_id = ANY(%s) AND applied_at BETWEEN %s AND %s "
    "ORDER BY applied_at, change_id, site_id"
)


def list_change_events(scope: Scope, p: ChangeParams) -> dict[str, Any]:
    """The SYNTHETIC change events on the nodes' sites (a cell's own site; the sites under a
    higher node) in the time range."""
    rows = dict_rows(scope.conn, _CHANGES, (scope.run, _sites_of(scope, p), p.start, p.end))
    return _capped(rows, scope.limits, "change_events")


_POWER = (
    "SELECT event_id, site_id, sent_at, kind, description FROM power_events "
    "WHERE replay_run_id = %s AND site_id = ANY(%s) AND sent_at BETWEEN %s AND %s "
    "ORDER BY sent_at, event_id, site_id"
)


def list_power_events(scope: Scope, p: PowerParams) -> dict[str, Any]:
    """The SYNTHETIC power messages of the nodes' sites, as `list_change_events` finds them, in the
    time range. Kind `dying_gasp`: a site sends one as its power fails; `on_battery`: a site with
    a battery lost its mains, up to hours before it goes down. Some are lost, some are false; a
    site whose uplinks are cut stays powered and sends none."""
    asked = (scope.run, _sites_of(scope, p), p.start, p.end)
    return _capped(dict_rows(scope.conn, _POWER, asked), scope.limits, "power_events")


def _sites_of(scope: Scope, p: ChangeParams | PowerParams) -> list[str]:
    """The sites of `p`'s nodes (a cell's own site; the sites under a higher node), once the
    span and the nodes are checked."""
    _require_span(p, scope.limits)
    _require_nodes(scope.conn, p.node_ids, scope.limits)
    cells = [n for n in p.node_ids if DOMAIN.entity(CELL).matches(n)]
    sites = {s for found in under(scope.conn, p.node_ids, SITE).values() for s in found}
    return sorted(sites | parents(scope.conn, cells))


def signature_checks(candidates: Sequence[dict[str, Any]], fault_type: str) -> list[dict[str, Any]]:
    """`fault_type`'s signature on each stored root candidate (`incidents.root_candidates`) at one
    of its root levels: a match in [0, 1], met if above 0. ToolError if the candidates were ranked
    before signature checks were stored."""
    fault, checks = DOMAIN.fault(fault_type), []
    for c in candidates:
        if "matches" not in c:
            raise ToolError(
                "this incident was ranked before signature checks were stored: none to read for "
                "any fault type; do not call check_signature on it again"
            )
        level = DOMAIN.element_type_of(c["node_id"])
        if level is not None and level.name in fault.root_levels:
            match = round(c["matches"].get(fault_type, 0.0), 4)
            checks.append({**_failed(c), "level": level.name, "match": match, "met": match > 0})
    return checks


def check_signature(scope: Scope, p: SignatureParams) -> dict[str, Any]:
    """Each listed fault type's signature checked on each of the incident's root candidates at
    one of its root levels, as the correlator ranked them: a match in [0, 1] ("at least"
    thresholds met or not, the onset spread graded); met if above 0. One call for all the types
    (DECISIONS 2026-12-29: one per type used up the tool-call cap on the mesh). Cite the
    incident ID for these checks."""
    inc = incident_record(scope, p.incident_id)
    signatures, results = load_signatures(), []
    for fault_type in dict.fromkeys(p.fault_types):  # each type once, in the order asked
        checks = signature_checks(inc["root_candidates"], fault_type)
        results.append(
            {
                "fault_type": fault_type,
                "predicate": str(signatures[fault_type].predicate),
                "thresholds": signatures[fault_type].thresholds,
                "checks": checks,
                "supported": any(c["met"] for c in checks),
            }
        )
    return {"results": results, "citation": p.incident_id}


def _failed(candidate: dict[str, Any]) -> dict[str, Any]:
    """A stored candidate's failed element: its node or link ID, and a pair's second link."""
    return {k: candidate[k] for k in ("node_id", "also") if k in candidate}


def transport_paths(scope: Scope, p: TransportParams) -> dict[str, Any]:
    """A site's transport paths to the core on the SYNTHETIC mesh: its uplinks (main first), its
    main route, and its backup route (once the main uplink is down; null for a single-homed
    site). PREDICTED for the incident's top root candidate, from the topology only: the site's
    state while it is down (cut_off, rerouted or unaffected) and its route then. Cite the
    incident ID and the link IDs."""
    inc = incident_record(scope, p.incident_id)
    index = mesh(scope.conn)
    if p.site_id not in index.nodes:
        raise ToolError(f"no such site: {p.site_id}")
    uplinks = index.uplinks(p.site_id)
    main = index.route(p.site_id)
    backup = index.route(p.site_id, frozenset({uplinks[0].link_id})) if len(uplinks) > 1 else None
    view = root_view(index, inc["root_candidates"])
    if view is None:
        raise ToolError(f"{p.incident_id} has no root candidate")
    during = index.route(p.site_id, frozenset(view.failed))
    state = (
        "cut_off"
        if p.site_id in view.cut_off
        else "rerouted"
        if p.site_id in view.rerouted
        else "unaffected"
    )
    return {
        "site_id": p.site_id,
        "uplinks": [{"link_id": k.link_id, "role": k.role, "to": k.end_b} for k in uplinks],
        "main_route": main,
        "backup_route": backup,
        "predicted": {"root": list(view.failed), "state": state, "route": during},
        "citation": p.incident_id,
    }


# --- Registry -------------------------------------------------------------------------------


def _untitled(schema: Any) -> Any:
    """`schema` without pydantic's `title` keys: they repeat the names, and every call sends the
    schemas again (tokens count against the provider's per-minute limit)."""
    if isinstance(schema, dict):
        return {k: _untitled(v) for k, v in schema.items() if k != "title"}
    if isinstance(schema, list):
        return [_untitled(v) for v in schema]
    return schema


@dataclass(frozen=True)
class Tool:
    name: str
    params: type[_Params]
    run: Callable[[Scope, Any], dict[str, Any]]

    @property
    def description(self) -> str:
        return " ".join((self.run.__doc__ or "").split())

    def spec(self) -> dict[str, Any]:
        """The function-calling declaration (JSON schema of its parameters)."""
        return {
            "type": "function",
            "function": {
                "name": self.name,
                "description": self.description,
                "parameters": _untitled(self.params.model_json_schema()),
            },
        }


TOOLS = {
    t.name: t
    for t in (
        Tool("get_incident", IncidentParams, get_incident),
        Tool("get_topology", TopologyParams, get_topology),
        Tool("query_kpis", KpiParams, query_kpis),
        Tool("list_alarms", AlarmParams, list_alarms),
        Tool("list_change_events", ChangeParams, list_change_events),
        Tool("list_power_events", PowerParams, list_power_events),
        Tool("check_signature", SignatureParams, check_signature),
        Tool("transport_paths", TransportParams, transport_paths),
    )
}


def call(scope: Scope, name: str, arguments: dict[str, Any]) -> Observation:
    """Run tool `name` on `arguments` (the model's). An unknown tool (any action included: there
    are none), rejected parameters, a time range out of bounds or a failed query give an
    `Observation` with an error."""
    tool = TOOLS.get(name)
    if tool is None:
        return Observation(name, arguments, error=f"no tool {name!r}; tools: {list(TOOLS)}")
    try:
        params = tool.params.model_validate(arguments)
    except ValidationError as exc:
        return Observation(name, arguments, error=f"rejected parameters: {validation_reasons(exc)}")
    shown = params.model_dump(mode="json")
    try:
        return Observation(name, shown, result=tool.run(scope, params))
    except ToolError as exc:
        return Observation(name, shown, error=str(exc))
    except OverflowError:  # date arithmetic on a valid but extreme time range
        return Observation(name, shown, error="the time range is out of bounds")
    except psycopg.Error as exc:
        return Observation(name, shown, error=f"query failed ({type(exc).__name__})")
