"""The agent's request queue (system-design step 3): insert-only writes, severity order, an
incident's open request, stranded requests and the worker's status."""

from __future__ import annotations

import uuid
from datetime import timedelta

from agent import queue
from agent.run import Question
from common.domain.loader import Severity
from tests.agent.conftest import INCIDENT, T0, FakeWriter, scope

QUESTION = Question(INCIDENT, "why?", "ops.test")
A, B = uuid.uuid4(), uuid.uuid4()


def test_enqueue_inserts_one_request_and_returns_its_id() -> None:
    writer = FakeWriter()
    request_id = queue.enqueue(writer, QUESTION)
    assert writer.inserted == [
        ("agent_requests", (request_id, INCIDENT, "why?", "ops.test"))
    ]  # fmt: skip


def test_the_next_request_is_the_first_in_severity_order() -> None:
    rows = [
        {"request_id": A, "incident_id": INCIDENT, "question": "q", "operator": "anna"},
        {"request_id": B, "incident_id": "INC-other", "question": "q", "operator": "ben"},
    ]
    _, db = scope({"FROM agent_requests r JOIN incidents": rows})
    assert queue.next_request(db) == queue.Request(A, Question(INCIDENT, "q", "anna"))
    [(_, params)] = db.asked
    assert params == ([s.value for s in Severity],)  # lowest first: served from the most severe
    _, empty = scope({})
    assert queue.next_request(empty) is None


def test_an_incidents_open_request_says_how_many_are_ahead_or_that_it_runs() -> None:
    queued = [{"request_id": B}, {"request_id": A}]
    _, db = scope({
        "LEFT JOIN agent_request_events": [
            {"request_id": A, "question": "why?", "running_since": None},
        ],
        "FROM agent_requests r JOIN incidents": queued,
    })  # fmt: skip
    assert queue.pending(db, INCIDENT) == queue.Pending(A, "why?", None, ahead=1)
    _, running = scope({
        "LEFT JOIN agent_request_events": [
            {"request_id": A, "question": "why?", "running_since": T0},
        ],
    })  # fmt: skip
    assert queue.pending(running, INCIDENT) == queue.Pending(A, "why?", T0, ahead=0)
    _, none = scope({})
    assert queue.pending(none, INCIDENT) is None


def test_each_state_is_one_insert() -> None:
    writer = FakeWriter()
    queue.record(writer, A, queue.RUNNING)
    queue.record(writer, A, queue.DONE, run_id=B)
    queue.record(writer, B, queue.FAILED, reason="no incident")
    assert writer.inserted == [
        ("agent_request_events", (A, "running", None, None)),
        ("agent_request_events", (A, "done", B, None)),
        ("agent_request_events", (B, "failed", None, "no incident")),
    ]


def test_requests_left_running_are_failed_never_run_again() -> None:
    _, db = scope({"JOIN agent_request_events e": [{"request_id": A}]})
    writer = FakeWriter()
    assert queue.fail_stranded(db, writer) == 1
    assert writer.inserted == [
        ("agent_request_events", (A, "failed", None, "the agent worker stopped during the run")),
    ]


def test_the_worker_status_comes_from_its_latest_heartbeat() -> None:
    writer = FakeWriter()
    queue.heartbeat(writer, None)
    assert writer.inserted == [("agent_worker_heartbeats", (None,))]
    stale = timedelta(seconds=90)
    _, db = scope({"FROM agent_worker_heartbeats": [{"alive": True, "paused_minutes": 4}]})
    assert queue.worker_status(db, stale) == queue.WorkerStatus(alive=True, paused_minutes=4)
    assert db.asked[0][1] == (stale,)
    _, closed = scope({"FROM agent_worker_heartbeats": [{"alive": True, "paused_minutes": -3}]})
    assert queue.worker_status(closed, stale).paused_minutes == 0  # paused in the past
    _, never = scope({})
    assert queue.worker_status(never, stale) == queue.WorkerStatus(alive=False, paused_minutes=0)
