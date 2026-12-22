"""The console's way into the agent (milestone 5, step C): one investigation, stored, logged."""

from __future__ import annotations

import logging
from contextlib import nullcontext
from types import SimpleNamespace
from typing import Any

import pytest

from agent import service
from agent.config import AgentDisabled, load_config
from agent.provider import Breaker, ProviderError
from agent.run import ANSWERED, FAILED, Question
from common.db import Role
from tests.agent.conftest import (
    AGENT_ON,
    INCIDENT,
    RUN,
    FakeClock,
    FakeWriter,
    ScriptedProvider,
    answer_text,
    scope,
    text_reply,
    world,
)

ON = AGENT_ON
QUESTION = Question(INCIDENT, service.DRAFT_QUESTION, "ops.test")


def test_ask_investigates_stores_and_logs_one_run(caplog: pytest.LogCaptureFixture) -> None:
    _, db = scope(world(**{"SELECT replay_run_id": [{"replay_run_id": RUN}]}))
    writer = FakeWriter()
    with caplog.at_level(logging.INFO, logger="agent.service"):
        record = service.ask(
            db, QUESTION, provider=ScriptedProvider([text_reply(answer_text())]), writer=writer,
            env=ON,
        )  # fmt: skip
    assert record.status == ANSWERED and record.operator == "ops.test"
    assert [t for t, _ in writer.inserted] == ["agent_runs", "agent_steps"]
    assert f"agent run {record.run_id} by ops.test: answered on m" in caplog.text  # C6
    assert "fake-key" not in caplog.text  # P6


def test_ask_refuses_when_the_agent_is_off_before_any_query() -> None:
    _, db = scope({})
    with pytest.raises(AgentDisabled):
        service.ask(db, QUESTION, provider=ScriptedProvider([]), writer=FakeWriter(), env={})
    assert db.asked == []
    assert service.disabled_reason({}) == "the ops agent is off (AGENT_ENABLED is not true)"
    assert service.disabled_reason(ON) is None


def test_ask_refuses_an_unknown_incident() -> None:
    _, db = scope({})
    with pytest.raises(LookupError, match="no incident"):
        service.ask(db, QUESTION, provider=ScriptedProvider([]), writer=FakeWriter(), env=ON)


def test_reusable_finds_the_verified_draft_of_the_same_question_and_logs_it(
    caplog: pytest.LogCaptureFixture,
) -> None:
    _, db = scope({"FROM agent_runs r": [{"run_id": "r1"}]})
    with caplog.at_level(logging.INFO, logger="agent.service"):
        assert service.reusable(db, QUESTION, env=ON) == "r1"
    [(_, params)] = db.asked
    assert params == (
        INCIDENT, service.DRAFT_QUESTION, ON["LLM_PROVIDER"], ON["LLM_MODEL"],
        service.EVAL_OPERATOR, ANSWERED, load_config().cache.max_age,
    )  # fmt: skip
    assert "reused agent run r1 for ops.test: no LLM call" in caplog.text  # C6


def test_reusable_is_none_without_a_matching_draft_and_refuses_when_off() -> None:
    _, db = scope({})
    assert service.reusable(db, QUESTION, env=ON) is None
    with pytest.raises(AgentDisabled):
        service.reusable(db, QUESTION, env={})


def test_while_the_breaker_is_open_ask_refuses_before_any_query_or_call(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    clock = FakeClock()
    shared = Breaker(load_config().circuit_breaker, clock)  # type: ignore[arg-type]
    monkeypatch.setattr(service, "breaker", lambda: shared)
    _, db = scope(world(**{"SELECT replay_run_id": [{"replay_run_id": RUN}]}))
    for _ in range(3):  # three refusals in a row (no retries, so no real backoff)
        record = service.ask(db, QUESTION, provider=ScriptedProvider([ProviderError("x (401)")]),
                             writer=FakeWriter(), env=ON)  # fmt: skip
        assert record.status == FAILED
    asked, provider = len(db.asked), ScriptedProvider([])
    with pytest.raises(service.AgentPaused, match="failed 3 times in a row; next try in 5 min"):
        service.ask(db, QUESTION, provider=provider, writer=FakeWriter(), env=ON)
    assert len(db.asked) == asked and provider.models == []  # nothing read, nothing called
    assert "paused" in (service.disabled_reason(ON) or "")
    clock.sleep(300)
    assert service.disabled_reason(ON) is None  # the pause is over: one run may try again


def test_enqueue_inserts_the_request_as_agent_writer(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    writer, roles = FakeWriter(), []

    def from_env(role: Role) -> Any:
        roles.append(role)
        return SimpleNamespace(connect=lambda: nullcontext(writer))

    monkeypatch.setattr(service.DbSettings, "from_env", from_env)
    with caplog.at_level(logging.INFO, logger="agent.service"):
        service.enqueue(QUESTION)
    assert roles == [Role.AGENT_WRITER] and [t for t, _ in writer.inserted] == ["agent_requests"]
    assert f"{INCIDENT}: agent request queued by ops.test" in caplog.text
