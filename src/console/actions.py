"""Human actions on incidents (milestone 4, step 6; specs/07-human-gate.md).

The one write path of the console: an action listed in `lifecycle.yaml`, taken by a logged-in
operator, changes an incident's status and human fields and appends its `incident_audit` row,
in one transaction, as the `console_writer` role (which can write nothing else: guardrail S4).
Anything `lifecycle.yaml` does not allow from the incident's current status is refused here,
before the database is touched (the database enforces the columns, this module the
transitions). Nothing here is callable without an operator name; the agent has no path to it
(Rule 4, guardrail A1).

A correction (the action marked `corrects`) stores the operator's category and root node, with
the root's level (from its ID format) and the severity and team the domain rule derives from
them (`Fault.severity_at`, as the classifier's labels), in `human_correction`: labeled data for a
reviewed retrain, never written over the classifier's labels. Unlike the classifier, whose
inconsistent labels are flagged, an inconsistent correction is refused: the operator is there to
fix it. Its root must be a ranked candidate or a node of the incident's own SYNTHETIC topology
(its cells, their sites and every ancestor up to the core; `correctable_roots`), at a level the
fault can be rooted at.
"""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass
from datetime import datetime
from typing import Any

from psycopg.types.json import Jsonb

from common.db import insert_into
from common.domain import load_domain


class Refused(ValueError):
    """The action is not allowed; the message says why (shown to the operator)."""


@dataclass(frozen=True)
class Correction:
    """An operator's corrected labels: a category from `faults.yaml` and, for a real fault, the
    root (a topology node or, milestone 10, a link ID)."""

    fault_category: str
    root_node_id: str | None
    note: str = ""

    def stored(self) -> dict[str, Any]:
        """The `human_correction` JSON: the correction with the root's level and the derived
        severity and team. Raises Refused if the category is unknown or cannot be rooted there."""
        domain = load_domain()
        fault = domain.faults.get(self.fault_category)
        if fault is None:
            raise Refused(f"unknown fault category {self.fault_category!r}")
        if not fault.is_real:  # nothing wrong: no root, severity or team
            return {"fault_category": fault.name, "note": self.note}
        level = domain.element_type_of(self.root_node_id or "")
        if level is None or level.name not in fault.root_levels:
            raise Refused(
                f"{fault.name} is rooted at {' or '.join(fault.root_levels)}; "
                f"pick a root node of that level"
            )
        return {
            "fault_category": fault.name,
            "severity": fault.severity_at(level.name),
            "owning_team": fault.team,
            "root_node_id": self.root_node_id,
            "root_node_level": level.name,
            "note": self.note,
        }


# The cells and every node above them (`parent_id`, up to the core), the core first.
_OWN_TOPOLOGY = (
    "WITH RECURSIVE up (node_id, parent_id, depth) AS ("
    "SELECT node_id, parent_id, 0 FROM topology_nodes WHERE node_id = ANY(%s) "
    "UNION SELECT n.node_id, n.parent_id, up.depth + 1 "
    "FROM topology_nodes n JOIN up ON n.node_id = up.parent_id"
    ") SELECT node_id FROM up GROUP BY node_id ORDER BY max(depth) DESC, node_id"
)


def own_topology(conn: Any, cells: Sequence[str]) -> list[str]:
    """`cells` and every node above them in the SYNTHETIC topology, the core first."""
    return [row[0] for row in conn.execute(_OWN_TOPOLOGY, (list(cells),)).fetchall()]


def correctable_roots(
    conn: Any, cells: Sequence[str], candidates: Sequence[dict[str, Any]]
) -> list[str]:
    """The roots a correction of an incident with `cells` and ranked `candidates` may name: the
    candidates in rank order, then the rest of its own topology (`own_topology`)."""
    ranked = [c["node_id"] for c in candidates]
    return ranked + [n for n in own_topology(conn, cells) if n not in ranked]


def target(status: str, action: str, correction: Correction | None) -> str:
    """The status `action` leads to from `status`. Raises Refused if `lifecycle.yaml` does not
    allow it, or if a correction is missing from a correcting action or given to another one."""
    life = load_domain().lifecycle
    spec = life.actions.get(action)
    if spec is None or status not in spec.from_:
        raise Refused(f"cannot {action} an incident that is {status}")
    if spec.corrects != (correction is not None):
        raise Refused(f"{action} {'needs' if spec.corrects else 'takes no'} correction")
    return spec.to


_SET = (
    "UPDATE incidents SET status = %s, human_decision_by = %s, "
    "human_correction = COALESCE(%s, human_correction) "
    "WHERE incident_id = %s AND status = %s AND stored_at = %s"
)
_AUDIT = insert_into(
    "incident_audit", ("incident_id", "actor", "action", "from_status", "to_status", "details")
)


def act(
    conn: Any,
    *,
    incident_id: str,
    action: str,
    operator: str,
    seen: datetime,
    correction: Correction | None = None,
) -> str:
    """Take `action` on `incident_id` as `operator` (the logged-in human) over `conn` (a
    `console_writer` connection); returns the new status. `seen`: the `stored_at` of the version
    the operator was shown. The update only applies if that is still the stored version (an
    incident changes while alarms join it, milestone 16) and the status is still the one the
    transition was checked against, so two operators acting at once cannot both move it.
    Raises Refused if the incident is unknown, the action is not allowed, a corrected root is
    outside the incident (`correctable_roots`), or the incident changed meanwhile; nothing is
    written then."""
    if not operator:
        raise Refused("no logged-in operator")
    stored = None if correction is None else correction.stored()
    with conn.transaction():
        row = conn.execute(
            "SELECT status, affected_cells, root_candidates FROM incidents "
            "WHERE incident_id = %s AND NOT withdrawn",
            (incident_id,),
        ).fetchone()
        if row is None:
            raise Refused(f"no incident {incident_id}")
        status, cells, candidates = row
        to = target(status, action, correction)
        root = None if stored is None else stored.get("root_node_id")
        if root is not None and root not in correctable_roots(conn, cells, candidates):
            raise Refused(f"{root} is not a candidate or in {incident_id}'s own topology")
        json = None if stored is None else Jsonb(stored)
        updated = conn.execute(_SET, (to, operator, json, incident_id, status, seen)).rowcount
        if updated != 1:
            raise Refused(f"{incident_id} changed meanwhile: check it as it is now, then act")
        details = {} if stored is None else {"correction": stored}
        conn.execute(_AUDIT, (incident_id, operator, action, status, to, Jsonb(details)))
    return to
