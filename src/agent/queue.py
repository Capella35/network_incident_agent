"""The ops agent's request queue (system-design step 3; DECISIONS 2026-12-22;
`infra/db/012_agent_queue.sql`).

The console enqueues an operator's question (`enqueue`); agent workers (`agent.worker`) take
them in order (`queued`: the most severe incident first, then the oldest) and record what
happened. Every write is an insert as `agent_writer`: a request's state is its latest event
(none: queued; `running`; then `done` with its run or `failed` with the reason), so nothing is
ever updated or deleted. Several workers share the queue (Milestone 7): a worker `claim`s a
request by inserting its `running` event, which the key (request_id, state) lets only one
worker do; a request is stranded only when its own worker stopped beating. The heartbeats say
which workers are up and whether their circuit breakers are open (`worker_status`). Reads go
over a `readonly` connection.
"""

from __future__ import annotations

import uuid
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Any

from psycopg import sql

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
_STRANDED = (  # running, never finished, its worker without a fresh heartbeat: it stopped
    "SELECT e.request_id FROM agent_request_events e WHERE e.state = 'running' "
    "AND NOT EXISTS (SELECT 1 FROM agent_request_events f WHERE f.request_id = e.request_id "
    "AND f.state IN ('done', 'failed')) "
    "AND NOT EXISTS (SELECT 1 FROM agent_worker_heartbeats h "
    "WHERE h.worker_id = e.worker_id AND h.at > now() - %s)"
)
_WORKERS = (  # the workers with a fresh heartbeat; paused only if every one of them is
    "WITH latest AS (SELECT DISTINCT ON (worker_id) worker_id, paused_until "
    "FROM agent_worker_heartbeats WHERE at > now() - %s ORDER BY worker_id, at DESC) "
    "SELECT count(*) AS alive, "
    "ceil(extract(epoch FROM min(coalesce(paused_until, now())) - now()) / 60) "
    "AS paused_minutes FROM latest"
)
_INSERT_REQUEST = insert_into(
    "agent_requests", ("request_id", "incident_id", "question", "operator")
)
_INSERT_EVENT = insert_into(
    "agent_request_events", ("request_id", "state", "worker_id", "run_id", "reason")
) + sql.SQL(" ON CONFLICT DO NOTHING")  # a state, or a second end, recorded twice is ignored
_INSERT_HEARTBEAT = insert_into("agent_worker_heartbeats", ("worker_id", "paused_until"))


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
    alive: int  # workers with a heartbeat within the staleness limit
    paused_minutes: int  # every live worker's circuit breaker is open that long (0: one is not)


def _queued(conn: Any) -> list[dict[str, Any]]:
    return dict_rows(conn, _QUEUED, (_SEVERITIES,))


def queued(conn: Any) -> list[Request]:
    """The requests no worker has taken, in the order to take them (the most severe incident
    first, then the oldest)."""
    return [
        Request(r["request_id"], Question(r["incident_id"], r["question"], r["operator"]))
        for r in _queued(conn)
    ]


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


def _insert_event(writer: Any, request_id: uuid.UUID, state: str, *, worker_id: str | None = None,
                  run_id: Any = None, reason: str | None = None) -> bool:  # fmt: skip
    """Insert one state event; whether it was new (False: that state was already recorded)."""
    values = (request_id, state, worker_id, run_id, reason)
    with writer.transaction():
        return bool(writer.execute(_INSERT_EVENT, values).rowcount == 1)


def claim(writer: Any, request_id: uuid.UUID, worker_id: str) -> bool:
    """Take `request_id` for `worker_id` by recording it running; False if another worker took
    it first (the key lets one `running` event in)."""
    return _insert_event(writer, request_id, RUNNING, worker_id=worker_id)


def record(writer: Any, request_id: uuid.UUID, state: str, *, run_id: Any = None,
           reason: str | None = None) -> None:  # fmt: skip
    """Append how `request_id` ended: `done` (with `run_id`) or `failed` (with `reason`). Only
    the first end is kept (migration 014): a run finished after a peer failed it as stranded
    stays failed."""
    _insert_event(writer, request_id, state, run_id=run_id, reason=reason)


def fail_stranded(conn: Any, writer: Any, stale_after: timedelta) -> int:
    """Fail every request left running by a worker with no heartbeat within `stale_after` (it
    stopped mid-run; never run twice: it may have spent its calls); how many. A live worker's
    run is left alone."""
    stranded = [r["request_id"] for r in dict_rows(conn, _STRANDED, (stale_after,))]
    for request_id in stranded:
        record(writer, request_id, FAILED, reason="the agent worker stopped during the run")
    return len(stranded)


def heartbeat(writer: Any, worker_id: str, paused_until: datetime | None) -> None:
    with writer.transaction():
        writer.execute(_INSERT_HEARTBEAT, (worker_id, paused_until))


def worker_status(conn: Any, stale_after: timedelta) -> WorkerStatus:
    """How many workers beat within `stale_after`, and how long until one of them is no longer
    paused (0: one is not paused, or none is up)."""
    rows = dict_rows(conn, _WORKERS, (stale_after,))
    alive = int(rows[0]["alive"]) if rows else 0
    paused = rows[0]["paused_minutes"] if alive else 0
    return WorkerStatus(alive, max(0, int(paused or 0)))
