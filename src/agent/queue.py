"""The ops agent's request queue (system-design step 3; DECISIONS 2026-12-22;
`infra/db/012_agent_queue.sql`).

The console enqueues an operator's question (`enqueue`); the agent worker (`agent.worker`) takes
the next one (`next_request`: the most severe incident first, then the oldest) and records what
happened to it. Every write is an insert as `agent_writer`: a request's state is its latest event
(none: queued; `running`; then `done` with its run or `failed` with the reason), so nothing is
ever updated or deleted. The worker's heartbeats say it is up and whether its circuit breaker is
open (`worker_status`). Reads go over a `readonly` connection.
"""

from __future__ import annotations

import uuid
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Any

from agent.run import Question
from common.db import dict_rows, insert_into
from common.domain.loader import Severity

RUNNING, DONE, FAILED = "running", "done", "failed"  # `agent_request_events.state`
_SEVERITIES = [s.value for s in Severity]  # lowest first: the queue serves from the end
_QUEUED = (  # every request not yet taken, in the order the worker takes them
    "SELECT r.request_id, r.incident_id, r.question, r.operator FROM agent_requests r "
    "JOIN incidents i USING (incident_id) WHERE NOT EXISTS "
    "(SELECT 1 FROM agent_request_events e WHERE e.request_id = r.request_id) "
    "ORDER BY array_position(%s::text[], i.severity) DESC NULLS LAST, r.requested_at"
)
_OPEN = (  # an incident's request not yet finished, and when it started running (if it did)
    "SELECT r.request_id, r.question, e.at AS running_since FROM agent_requests r "
    "LEFT JOIN agent_request_events e ON e.request_id = r.request_id AND e.state = 'running' "
    "WHERE r.incident_id = %s AND NOT EXISTS (SELECT 1 FROM agent_request_events f "
    "WHERE f.request_id = r.request_id AND f.state IN ('done', 'failed')) "
    "ORDER BY r.requested_at DESC LIMIT 1"
)
_STRANDED = (  # running, never finished: the worker stopped mid-run
    "SELECT r.request_id FROM agent_requests r JOIN agent_request_events e "
    "ON e.request_id = r.request_id AND e.state = 'running' WHERE NOT EXISTS "
    "(SELECT 1 FROM agent_request_events f WHERE f.request_id = r.request_id "
    "AND f.state IN ('done', 'failed'))"
)
_WORKER = (
    "SELECT now() - at < %s AS alive, "
    "ceil(extract(epoch FROM paused_until - now()) / 60) AS paused_minutes "
    "FROM agent_worker_heartbeats ORDER BY at DESC LIMIT 1"
)
_INSERT_REQUEST = insert_into(
    "agent_requests", ("request_id", "incident_id", "question", "operator")
)
_INSERT_EVENT = insert_into("agent_request_events", ("request_id", "state", "run_id", "reason"))
_INSERT_HEARTBEAT = insert_into("agent_worker_heartbeats", ("paused_until",))


@dataclass(frozen=True)
class Request:
    request_id: uuid.UUID
    question: Question


@dataclass(frozen=True)
class Pending:
    """An incident's open request: queued (`ahead` requests before it) or running."""

    request_id: uuid.UUID
    question: str
    running_since: datetime | None
    ahead: int


@dataclass(frozen=True)
class WorkerStatus:
    alive: bool  # a heartbeat within the staleness limit
    paused_minutes: int  # the circuit breaker is open for that long (0: closed)


def _queued(conn: Any) -> list[dict[str, Any]]:
    return dict_rows(conn, _QUEUED, (_SEVERITIES,))


def next_request(conn: Any) -> Request | None:
    """The request the worker takes next (the most severe incident, then the oldest), or None."""
    rows = _queued(conn)
    if not rows:
        return None
    row = rows[0]
    question = Question(row["incident_id"], row["question"], row["operator"])
    return Request(row["request_id"], question)


def pending(conn: Any, incident_id: str) -> Pending | None:
    """`incident_id`'s open request, or None."""
    rows = dict_rows(conn, _OPEN, (incident_id,))
    if not rows:
        return None
    row = rows[0]
    order = [r["request_id"] for r in _queued(conn)]
    ahead = order.index(row["request_id"]) if row["request_id"] in order else 0
    return Pending(row["request_id"], row["question"], row["running_since"], ahead)


def enqueue(writer: Any, question: Question) -> uuid.UUID:
    """Insert `question` as a new request (an `agent_writer` connection); its ID."""
    request_id = uuid.uuid4()
    with writer.transaction():
        writer.execute(
            _INSERT_REQUEST,
            (request_id, question.incident_id, question.text, question.operator),
        )
    return request_id


def record(writer: Any, request_id: uuid.UUID, state: str, *, run_id: Any = None,
           reason: str | None = None) -> None:  # fmt: skip
    """Append `request_id`'s next state: `running`, `done` (with `run_id`) or `failed` (with
    `reason`). The table's key refuses a state recorded twice."""
    with writer.transaction():
        writer.execute(_INSERT_EVENT, (request_id, state, run_id, reason))


def fail_stranded(conn: Any, writer: Any) -> int:
    """Mark every request left running by a stopped worker as failed (never run twice: it may
    have spent its calls already); how many."""
    stranded = [r["request_id"] for r in dict_rows(conn, _STRANDED)]
    for request_id in stranded:
        record(writer, request_id, FAILED, reason="the agent worker stopped during the run")
    return len(stranded)


def heartbeat(writer: Any, paused_until: datetime | None) -> None:
    with writer.transaction():
        writer.execute(_INSERT_HEARTBEAT, (paused_until,))


def worker_status(conn: Any, stale_after: timedelta) -> WorkerStatus:
    """Whether the worker beat within `stale_after`, and how long its breaker stays open."""
    rows = dict_rows(conn, _WORKER, (stale_after,))
    if not rows:
        return WorkerStatus(alive=False, paused_minutes=0)
    paused = rows[0]["paused_minutes"]
    return WorkerStatus(bool(rows[0]["alive"]), max(0, int(paused or 0)))
