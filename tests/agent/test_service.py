"""The console's way into the agent (milestone 5, step C): one investigation, stored, logged."""

from __future__ import annotations

import logging

import pytest

from agent import service
from agent.config import AgentDisabled
from agent.run import ANSWERED, Question
from tests.agent.conftest import (
    INCIDENT,
    RUN,
    ScriptedProvider,
    answer_text,
    scope,
    text_reply,
    world,
)
from tests.agent.test_run import FakeWriter

ON = {"AGENT_ENABLED": "true", "LLM_PROVIDER": "groq", "LLM_MODEL": "m", "LLM_API_KEY": "fake-key"}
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
