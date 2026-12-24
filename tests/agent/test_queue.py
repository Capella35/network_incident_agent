"""The agent's request queue (system-design step 3; several workers, Milestone 7 step 1):
insert-only writes, severity order, one claim per request, an incident's open request, stranded
requests per worker and the workers' status."""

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


def test_queued_requests_come_in_severity_order() -> None:
    rows = [
        {"request_id": A, "incident_id": INCIDENT, "question": "q", "operator": "anna"},
        {"request_id": B, "incident_id": "INC-other", "question": "q", "operator": "ben"},
    ]
    _, db = scope({"FROM agent_requests r JOIN incidents": rows})
    assert queue.queued(db) == [
        queue.Request(A, Question(INCIDENT, "q", "anna")),
        queue.Request(B, Question("INC-other", "q", "ben")),
    ]
    [(_, params)] = db.asked
    assert params == ([s.value for s in Severity],)  # lowest first: served from the most severe
    _, empty = scope({})
    assert queue.queued(empty) == []


def test_only_one_worker_wins_a_claim() -> None:
    writer = FakeWriter()
    assert queue.claim(writer, A, "w1") is True
    assert queue.claim(writer, A, "w2") is False  # the key lets one `running` event in
    assert queue.claim(writer, B, "w2") is True
    assert writer.inserted == [
        ("agent_request_events", (A, "running", "w1", None, None)),
        ("agent_request_events", (B, "running", "w2", None, None)),
    ]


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


def test_each_end_is_one_insert_and_a_repeat_is_ignored() -> None:
    writer = FakeWriter()
    queue.record(writer, A, queue.DONE, run_id=B)
    queue.record(writer, B, queue.FAILED, reason="no incident")
    queue.record(writer, B, queue.FAILED, reason="again")  # two workers failing one request
    assert writer.inserted == [
        ("agent_request_events", (A, "done", None, B, None)),
        ("agent_request_events", (B, "failed", None, None, "no incident")),
    ]


def test_a_request_ends_once_the_first_end_kept() -> None:
    """A peer failed the run as stranded, then its own worker finished it: it stays failed."""
    writer = FakeWriter()
    queue.record(writer, A, queue.FAILED, reason="the agent worker stopped during the run")
    queue.record(writer, A, queue.DONE, run_id=B)
    assert [values[1] for _table, values in writer.inserted] == ["failed"]


def test_requests_whose_worker_stopped_are_failed_never_run_again() -> None:
    stale = timedelta(seconds=90)
    _, db = scope({"FROM agent_request_events e WHERE e.state = 'running'": [{"request_id": A}]})
    writer = FakeWriter()
    assert queue.fail_stranded(db, writer, stale) == 1
    assert writer.inserted == [
        ("agent_request_events",
         (A, "failed", None, None, "the agent worker stopped during the run")),
    ]  # fmt: skip
    [(query, params)] = db.asked
    assert params == (stale,) and "h.worker_id = e.worker_id" in query  # its own worker only


def test_the_workers_status_comes_from_their_latest_heartbeats() -> None:
    writer = FakeWriter()
    queue.heartbeat(writer, "w1", None)
    assert writer.inserted == [("agent_worker_heartbeats", ("w1", None))]
    stale = timedelta(seconds=90)
    _, db = scope({"FROM agent_worker_heartbeats": [{"alive": 2, "paused_minutes": 4}]})
    assert queue.worker_status(db, stale) == queue.WorkerStatus(alive=2, paused_minutes=4)
    assert db.asked[0][1] == (stale,)
    _, closed = scope({"FROM agent_worker_heartbeats": [{"alive": 1, "paused_minutes": -3}]})
    assert queue.worker_status(closed, stale).paused_minutes == 0  # paused in the past
    _, none = scope({"FROM agent_worker_heartbeats": [{"alive": 0, "paused_minutes": None}]})
    assert queue.worker_status(none, stale) == queue.WorkerStatus(alive=0, paused_minutes=0)
