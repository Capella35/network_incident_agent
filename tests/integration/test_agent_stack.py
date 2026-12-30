"""The ops agent against the running Postgres (milestone 5, step A; guardrails S4, A2, P1).

- `agent_writer` inserts agent runs and steps and nothing else: no read, no incident field, no
  audit row, no update or delete of a run.
- Every tool runs as `readonly` on a stored incident and returns a result, not an error.
"""

from __future__ import annotations

import json
import uuid
from collections.abc import Iterator
from datetime import timedelta
from typing import Any

import psycopg
import pytest
from psycopg.types.json import Jsonb

from agent import queue, service
from agent.config import LlmSettings, load_config
from agent.prompt import UNKNOWN
from agent.provider import Llm
from agent.run import ANSWERED, Question, investigate, store
from agent.tools import Scope, call
from common.db import Role, dict_rows
from common.domain import load_domain
from common.domain.loader import Severity
from tests.agent.conftest import FakeClock, ScriptedProvider, text_reply, tool_reply
from tests.integration.conftest import incident_id, settings_for
from tests.k8s import one

pytestmark = pytest.mark.integration
REFUSED = psycopg.errors.InsufficientPrivilege

_RUN = (
    "INSERT INTO agent_runs (run_id, incident_id, question, operator, provider, model, "
    "started_at, finished_at, status, answer, llm_calls, tool_calls, tokens_in, tokens_out) "
    "VALUES (%s, 'INC-x', 'why?', 'ops.test', 'openai', 'm', now(), now(), 'answered', %s, "
    "1, 0, 10, 5)"
)


@pytest.fixture
def agent_writer() -> Iterator[psycopg.Connection[Any]]:
    with settings_for(Role.AGENT_WRITER).connect() as conn, conn.transaction(force_rollback=True):
        yield conn


def _refused(conn: psycopg.Connection[Any], query: str) -> None:
    with pytest.raises(REFUSED), conn.transaction():  # a savepoint: the test goes on after it
        conn.execute(query)


def test_the_agent_writer_inserts_a_run_and_its_steps(
    agent_writer: psycopg.Connection[Any],
) -> None:
    run = uuid.uuid4()
    agent_writer.execute(_RUN, (run, Jsonb({"answer": "x"})))
    agent_writer.execute(
        "INSERT INTO agent_steps (run_id, step, kind, at, model, outcome) "
        "VALUES (%s, 1, 'llm', now(), 'm', 'ok')",
        (run,),
    )


@pytest.mark.parametrize(
    "query",
    [
        "SELECT 1 FROM agent_runs",  # it writes its own rows; it reads nothing
        "SELECT 1 FROM incidents",
        "SELECT 1 FROM telemetry_raw",
        "UPDATE agent_runs SET status = 'failed'",
        "DELETE FROM agent_steps",
        "UPDATE incidents SET status = status",
        "INSERT INTO incident_audit (incident_id) VALUES ('INC-x')",
    ],
)
def test_the_agent_writer_does_nothing_else(
    agent_writer: psycopg.Connection[Any], query: str
) -> None:
    _refused(agent_writer, query)


@pytest.fixture
def investigation() -> Iterator[tuple[Scope, dict[str, Any]]]:
    """A `readonly` scope on a stored incident whose top candidate was checked against at least
    one signature (a candidate no fault type may be rooted at has none: nothing to check) and is a
    topology node (the node tools below take its root; a link root is `transport_paths`')."""
    with settings_for(Role.READONLY).connect() as conn:
        rows = dict_rows(
            conn,
            "SELECT incident_id, replay_run_id, opened_at, root_node_id, root_candidates "
            "FROM incidents WHERE root_candidates -> 0 -> 'matches' <> '{}'::jsonb "
            "AND root_node_level <> %s ORDER BY stored_at DESC LIMIT 1",
            (load_domain().transport_type().name,),
        )
        if not rows:
            pytest.skip("no ranked incidents stored: replay a day with detect, sink, correlate")
        yield Scope(conn, rows[0]["replay_run_id"], load_config().tools), rows[0]


def test_every_tool_answers_on_a_stored_incident(
    investigation: tuple[Scope, dict[str, Any]],
) -> None:
    scope, inc = investigation
    root, start = inc["root_node_id"], inc["opened_at"]
    window = {"start": (start - timedelta(hours=1)).isoformat(), "end": start.isoformat()}
    fault = inc["root_candidates"][0]["signature"] or next(
        iter(inc["root_candidates"][0]["matches"])
    )
    calls = {
        "get_incident": {"incident_id": inc["incident_id"]},
        "get_topology": {"node_id": root, "depth": 1},
        "query_kpis": {"node_ids": [root], "kpis": ["load_ratio"], **window},
        "list_alarms": {"node_id": root, **window},
        "list_change_events": {"node_ids": [root], **window},
        "check_signature": {"fault_types": [fault], "incident_id": inc["incident_id"]},
    }
    for name, args in calls.items():
        obs = call(scope, name, args)
        assert obs.error is None, f"{name}: {obs.error}"
    topo = call(scope, "get_topology", calls["get_topology"]).result
    assert topo is not None and topo["node"]["node_id"] == root


def test_a_scripted_investigation_on_a_stored_incident_is_stored_as_agent_writer(
    investigation: tuple[Scope, dict[str, Any]], agent_writer: psycopg.Connection[Any]
) -> None:
    """M5 Step B: the loop on real rows (readonly tools, the answer check) and its record
    inserted by `agent_writer` under the table's constraints (rolled back)."""
    scope, inc = investigation
    answer = json.dumps({"answer": "x", "fault_type": UNKNOWN, "citations": [inc["incident_id"]]})
    provider = ScriptedProvider(
        [tool_reply("get_incident", incident_id=inc["incident_id"]), text_reply(answer)]
    )
    llm = Llm(provider, LlmSettings("openai", "scripted", "fake-key"), load_config(), FakeClock())
    record = investigate(
        scope, llm, Question(inc["incident_id"], "why?", "ops.test"), max_tool_calls=8
    )
    assert record.status == ANSWERED, record.check_errors
    store(agent_writer, record)


def test_a_console_draft_through_the_service_is_stored(
    investigation: tuple[Scope, dict[str, Any]], agent_writer: psycopg.Connection[Any]
) -> None:
    """M5 Step C: `service.ask` as the console calls it: the tools read as `readonly`, the run is
    inserted by `agent_writer` under the table's constraints (rolled back with the fixture)."""
    scope, inc = investigation
    answer = json.dumps({"answer": "x", "fault_type": UNKNOWN, "citations": [inc["incident_id"]]})
    env = {"AGENT_ENABLED": "true", "LLM_PROVIDER": "openai", "LLM_MODEL": "scripted",
           "LLM_API_KEY": "fake-key"}  # fmt: skip
    record = service.ask(
        scope.conn,
        Question(inc["incident_id"], service.DRAFT_QUESTION, "ops.test"),
        provider=ScriptedProvider([text_reply(answer)]),
        writer=agent_writer,
        env=env,
    )
    assert record.status == ANSWERED


def test_the_reuse_lookup_runs_as_readonly() -> None:
    """The answer cache's query on the real schema (`readonly` reads runs, incidents and the
    audit); an unknown incident has no draft to reuse."""
    env = {"AGENT_ENABLED": "true", "LLM_PROVIDER": "openai", "LLM_MODEL": "m",
           "LLM_API_KEY": "fake-key"}  # fmt: skip
    with settings_for(Role.READONLY).connect() as conn:
        assert service.reusable(conn, Question("INC-none", "why?", "ops.test"), env=env) is None


def test_the_agent_writer_queues_requests_insert_only(
    agent_writer: psycopg.Connection[Any],
) -> None:
    """Step 3 and Milestone 7: a request, its claim and a heartbeat are inserted; of two workers
    claiming one request only the first wins (`ON CONFLICT DO NOTHING` needs no grant beyond
    INSERT); nothing in the queue is read, updated or deleted by `agent_writer` (S4)."""
    question = Question(incident_id(), "why?", "ops.test")
    request_id = queue.enqueue(agent_writer, question)
    assert queue.claim(agent_writer, request_id, "worker-a") is True
    assert queue.claim(agent_writer, request_id, "worker-b") is False
    queue.heartbeat(agent_writer, "worker-a", None)
    _refused(agent_writer, "SELECT * FROM agent_requests")
    _refused(agent_writer, "UPDATE agent_requests SET question = 'x'")
    _refused(agent_writer, "DELETE FROM agent_request_events")


def test_a_request_ends_once_on_the_real_schema(agent_writer: psycopg.Connection[Any]) -> None:
    """Milestone 7 step 4 (migration 014): after a peer failed a run as stranded, its worker's
    `done` is ignored, with INSERT only (rolled back)."""
    request_id = queue.enqueue(agent_writer, Question(incident_id(), "why?", "ops.test"))
    run = uuid.uuid4()
    agent_writer.execute(_RUN, (run, Jsonb({"answer": "x"})))
    assert queue.claim(agent_writer, request_id, "worker-a") is True
    queue.record(agent_writer, request_id, queue.FAILED, reason="the agent worker stopped")
    queue.record(agent_writer, request_id, queue.DONE, run_id=run)  # ignored, no error
    with pytest.raises(psycopg.errors.UniqueViolation), agent_writer.transaction():
        agent_writer.execute(
            "INSERT INTO agent_request_events (request_id, state, run_id) VALUES (%s, 'done', %s)",
            (request_id, run),
        )


def test_the_stranded_sweep_runs_on_the_real_schema(agent_writer: psycopg.Connection[Any]) -> None:
    """Milestone 7: the per-worker stranded query runs as `readonly` and its failures insert as
    `agent_writer` (rolled back: the shared database keeps no test row; the behavior with two
    live workers is checked in Compose, BUILD_LOG 2026-12-22)."""
    with settings_for(Role.READONLY).connect() as conn:
        assert queue.fail_stranded(conn, agent_writer, timedelta(seconds=90)) >= 0


def test_the_queue_reads_run_as_readonly_in_severity_order() -> None:
    """Step 3: the queue's reads on the real schema, and its order: the most severe first, an
    unlabeled incident last."""
    with settings_for(Role.READONLY).connect() as conn:
        assert queue.pending(conn, "INC-none") is None
        assert isinstance(queue.worker_status(conn, timedelta(seconds=90)), queue.WorkerStatus)
        queue.queued(conn)  # whatever is queued: the query runs
        rows = conn.execute(
            "SELECT s FROM unnest(ARRAY['minor', NULL, 'critical', 'major']) AS s "
            "ORDER BY array_position(%s::text[], s) DESC NULLS LAST",
            ([s.value for s in Severity],),
        ).fetchall()
    assert [r[0] for r in rows] == ["critical", "major", "minor", None]


def test_the_autoscaler_query_counts_the_queue_as_readonly() -> None:
    """Milestone 7 step 3: KEDA's query (`infra/k8s/app/agent-worker-scaler.yaml`) runs as
    `readonly` on the real schema and counts at least every queued request (it adds the running)."""
    [trigger] = one("ScaledObject", "agent-worker")["spec"]["triggers"]
    with settings_for(Role.READONLY).connect() as conn:
        [(count,)] = conn.execute(trigger["metadata"]["query"]).fetchall()
        assert int(count) >= len(queue.queued(conn))
