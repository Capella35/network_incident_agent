"""The agent worker (system-design step 3; several workers, Milestone 7 step 1): a worker claims a
queued request before running it through `service.ask`, so two workers never run the same one;
nothing is taken while the agent is off or its circuit breaker is open."""

from __future__ import annotations

import uuid
from typing import Any

import psycopg
import pytest

from agent import queue, service, worker
from agent.config import load_config
from agent.run import Question
from common import process
from common.db import DbSettings
from tests.agent.conftest import AGENT_ON, INCIDENT, FakeWriter, scope
from tests.fakes import FakeDbSettings

REQUEST = queue.Request(uuid.uuid4(), Question(INCIDENT, "why?", "ops.test"))
OTHER = queue.Request(uuid.uuid4(), Question("INC-other", "why?", "ops.test"))
RUN_ID = uuid.uuid4()


@pytest.fixture
def agent_on(monkeypatch: pytest.MonkeyPatch) -> list[Question]:
    """The agent on, `REQUEST` then `OTHER` queued (as a worker reads them: still listed after a
    claim it has not seen), `service.ask` replaced: records each question run."""
    for key, value in AGENT_ON.items():
        monkeypatch.setenv(key, value)
    asked: list[Question] = []

    def ask(_conn: Any, question: Question, *, writer: Any) -> Any:
        asked.append(question)
        return type("Run", (), {"run_id": RUN_ID})()

    monkeypatch.setattr(service, "ask", ask)
    monkeypatch.setattr(queue, "queued", lambda _conn: [REQUEST, OTHER])
    return asked


def _states(writer: FakeWriter) -> list[tuple[Any, ...]]:
    return [tuple(values) for table, values in writer.inserted if table == "agent_request_events"]


def test_a_claimed_request_runs_and_is_recorded_done(agent_on: list[Question]) -> None:
    writer = FakeWriter()
    assert worker.serve_one(scope({})[1], writer, "w1") is True
    assert agent_on == [REQUEST.question]
    assert _states(writer) == [
        (REQUEST.request_id, "running", "w1", None, None),
        (REQUEST.request_id, "done", None, RUN_ID, None),
    ]


def test_two_workers_never_run_the_same_request(agent_on: list[Question]) -> None:
    """Both read the same queue; the second loses the claim on the first request and takes the
    next one."""
    shared = FakeWriter()  # one database
    assert worker.serve_one(scope({})[1], shared, "w1") is True
    assert worker.serve_one(scope({})[1], shared, "w2") is True
    assert agent_on == [REQUEST.question, OTHER.question]
    running = [s for s in _states(shared) if s[1] == "running"]
    assert running == [
        (REQUEST.request_id, "running", "w1", None, None),
        (OTHER.request_id, "running", "w2", None, None),
    ]
    assert worker.serve_one(scope({})[1], shared, "w3") is False  # both claimed: nothing left


@pytest.mark.parametrize(
    ("error", "reason"),
    [
        (LookupError("no incident INC-x"), "no incident INC-x"),
        (psycopg.OperationalError("password authentication failed"),
         "the database refused the run (OperationalError)"),
    ],
)  # fmt: skip
def test_a_request_that_cannot_run_is_failed_with_the_reason(
    agent_on: list[Question], monkeypatch: pytest.MonkeyPatch, error: Exception, reason: str
) -> None:
    def ask(*_args: Any, **_kw: Any) -> Any:
        raise error

    monkeypatch.setattr(service, "ask", ask)
    writer = FakeWriter()
    assert worker.serve_one(scope({})[1], writer, "w1") is True
    assert _states(writer)[-1] == (REQUEST.request_id, "failed", None, None, reason)
    assert "password" not in str(_states(writer))  # no database detail kept


def test_nothing_is_taken_while_the_agent_is_off_or_paused(
    agent_on: list[Question], monkeypatch: pytest.MonkeyPatch
) -> None:
    writer = FakeWriter()
    monkeypatch.setenv("AGENT_ENABLED", "false")
    assert worker.serve_one(scope({})[1], writer, "w1") is False
    monkeypatch.setenv("AGENT_ENABLED", "true")
    for _ in range(load_config().circuit_breaker.failures):
        service.breaker().record(ok=False)
    assert worker.paused_until() is not None
    assert worker.serve_one(scope({})[1], writer, "w1") is False
    assert writer.inserted == [] and agent_on == []  # the requests stay queued


def test_an_empty_queue_takes_nothing(
    agent_on: list[Question], monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(queue, "queued", lambda _conn: [])
    assert worker.serve_one(scope({})[1], FakeWriter(), "w1") is False
    assert worker.paused_until() is None  # the breaker is closed


def test_the_loop_runs_requests_and_fails_stranded_ones_when_idle_until_stopped(
    agent_on: list[Question], monkeypatch: pytest.MonkeyPatch
) -> None:
    taken = iter([True, False, True])
    monkeypatch.setattr(worker, "serve_one", lambda _conn, _writer, _id: next(taken))
    sweeps: list[Any] = []
    monkeypatch.setattr(queue, "fail_stranded", lambda _c, _w, stale: sweeps.append(stale))
    checks = iter([False, False, False, True])
    waits: list[float] = []
    assert worker.serve(None, None, "w1", lambda: next(checks), waits.append) == 2
    cfg = load_config().worker
    assert waits == [cfg.poll_seconds] and sweeps == [cfg.stale_after]


def test_each_worker_gets_its_own_name() -> None:
    first, second = worker.new_worker_id(), worker.new_worker_id()
    assert first != second and first.rsplit("-", 1)[0] == second.rsplit("-", 1)[0]  # same host


def test_a_worker_whose_heartbeat_stopped_stops_too(monkeypatch: pytest.MonkeyPatch) -> None:
    """Its peers would fail its runs as stranded: it exits (1) to be restarted, not served on."""
    conn = type("Conn", (), {"autocommit": False})()
    monkeypatch.setattr(DbSettings, "from_env", lambda _role: FakeDbSettings(conn))
    monkeypatch.setattr(process, "stop_on_signals", lambda _log: lambda: False)
    monkeypatch.setattr(queue, "fail_stranded", lambda *_a: 0)
    monkeypatch.setattr(queue, "heartbeat", lambda *_a: None)
    monkeypatch.setattr(worker, "beat_until", lambda *_a: None)  # the thread ends at once
    monkeypatch.setattr(worker, "serve_one", lambda *_a: False)
    assert worker.main() == 1
