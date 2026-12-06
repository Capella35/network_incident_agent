"""One investigation end to end with a scripted model (milestone 5, step B; specs/06-ops-agent.md
§1, §5; guardrails C4, C5, C6, A4), including the four test-plan notes fixed on 2026-11-28
(`specs/milestones/milestone-5.md`)."""

from __future__ import annotations

import json
from contextlib import nullcontext
from typing import Any

from psycopg.types.json import Jsonb

from agent import run as agent_run
from agent.config import LlmSettings, load_config
from agent.prompt import UNKNOWN
from agent.provider import Llm, Reply, Retryable, ToolCall
from agent.run import ANSWERED, FAILED, UNVERIFIED, Question, RunRecord, investigate, store
from tests.agent.conftest import (
    ALARM,
    CELL,
    CELL_FAULT,
    INCIDENT,
    FakeClock,
    ScriptedProvider,
    answer_text,
    scope,
    text_reply,
    tool_reply,
    world,
)

CAP = load_config().caps.tool_calls_per_question  # C4: 8
RIGHT = answer_text(
    answer="cell down",
    root_node=CELL,
    fault_type=CELL_FAULT,
    hypotheses=[{"fault_type": CELL_FAULT, "status": "supported",
                 "checks": [{"predicate": "cell_down", "value": True, "citation": INCIDENT}]}],
    citations=[INCIDENT, ALARM],
)  # fmt: skip
CHECK = {"fault_type": CELL_FAULT, "incident_id": INCIDENT}


def run(script: list[Any], **db: Any) -> tuple[RunRecord, ScriptedProvider]:
    sc, _ = scope(world(**db))
    provider = ScriptedProvider(script)
    llm = Llm(
        provider, LlmSettings("groq", "model-a", None, "fake-key"), load_config(), FakeClock()
    )  # type: ignore[arg-type]
    record = investigate(sc, llm, Question(INCIDENT, "why?", "ops.test"), max_tool_calls=CAP)
    return record, provider


def kinds(r: RunRecord) -> list[str]:
    return [s.tool or s.kind for s in r.steps]


def test_a_checked_answer_is_stored_as_answered_with_its_whole_trace() -> None:
    r, provider = run([
        tool_reply("get_incident", incident_id=INCIDENT),
        tool_reply("check_signature", **CHECK),
        text_reply(RIGHT),
    ])  # fmt: skip
    assert (r.status, r.check_errors, r.answer["root_node"]) == (ANSWERED, [], CELL)  # type: ignore[index]
    # C6: every LLM call and tool call, numbered in order
    assert kinds(r) == ["llm", "get_incident", "llm", "check_signature", "llm"]
    assert [s.step for s in r.steps] == [1, 2, 3, 4, 5]
    assert (r.llm_calls, r.tool_calls, r.tokens_in) == (3, 2, 30)
    assert r.steps[0].reasoning == "thinking" and r.steps[1].params == {"incident_id": INCIDENT}
    # the tool result went back to the model as data, under its call ID
    tool_msg = provider.seen[1][-1]
    assert tool_msg["role"] == "tool" and json.loads(tool_msg["content"])["tool"] == "get_incident"


def test_a_failing_tool_is_an_observation_counted_traced_and_the_run_still_answers() -> None:
    r, provider = run([
        tool_reply("query_kpis", node_ids=["nope"], kpis=["x"], start="a", end="b"),
        text_reply(answer_text()),
    ])  # fmt: skip
    assert r.status == ANSWERED and r.answer["fault_type"] == UNKNOWN  # type: ignore[index]
    assert r.tool_calls == 1  # counts against C4
    assert r.steps[1].tool == "query_kpis" and "rejected parameters" in (r.steps[1].error or "")
    assert "rejected parameters" in provider.seen[1][-1]["content"]  # the model saw the error


def test_at_the_tool_call_cap_the_answer_is_unknown_unverified_citing_the_checks() -> None:
    script = [tool_reply("check_signature", **CHECK)] + [
        tool_reply("get_incident", incident_id=INCIDENT) for _ in range(CAP)
    ]
    r, provider = run(script)
    assert r.status == UNVERIFIED and r.tool_calls == CAP
    assert r.check_errors == [f"tool-call cap ({CAP}) reached with no conclusion"]
    assert r.answer is not None and r.answer["fault_type"] == UNKNOWN
    assert r.answer["hypotheses"][0]["fault_type"] == CELL_FAULT
    assert r.answer["hypotheses"][0]["checks"][0]["citation"] == INCIDENT
    assert kinds(r).count("llm") == CAP + 1 and not provider.script  # never past the cap


def test_retries_exhausted_fail_the_run_with_its_reason_and_no_draft() -> None:
    r, provider = run([Retryable("rate limited (429)")] * 4)
    assert (r.status, r.answer) == (FAILED, None)
    assert r.failure_reason == "gave up after 3 retries: rate limited (429)"
    assert provider.models == ["model-a"] * 4  # no fallback configured, no other provider
    assert [s.outcome for s in r.steps] == ["retry: rate limited (429)"] * 4  # traced


def test_a_failed_check_gets_one_retry_with_the_problems() -> None:
    fake = answer_text(citations=["CHG-999"])
    r, provider = run([text_reply(fake), text_reply(answer_text())], **{"FROM change_events": []})
    assert r.status == ANSWERED and r.llm_calls == 2
    assert "CHG-999: no such change event" in provider.seen[1][-1]["content"]


def test_a_fabricated_citation_twice_is_unverified() -> None:
    fake = answer_text(citations=["CHG-999"])
    r, _ = run([text_reply(fake), text_reply(fake)], **{"FROM change_events": []})
    assert r.status == UNVERIFIED
    assert r.check_errors == ["citation CHG-999: no such change event in this run"]


def test_a_supported_claim_without_its_check_is_refused() -> None:
    r, _ = run([text_reply(RIGHT), text_reply(RIGHT)])  # never called check_signature
    assert r.status == UNVERIFIED
    assert f"{CELL_FAULT} marked supported without a check_signature result" in r.check_errors


def test_a_reply_without_json_is_unverified_unknown() -> None:
    r, _ = run([text_reply("I think it's the cell."), text_reply("Still the cell.")])
    assert r.status == UNVERIFIED and r.answer["fault_type"] == UNKNOWN  # type: ignore[index]


def test_arguments_that_are_not_json_are_an_observation() -> None:
    bad = Reply(None, None, (ToolCall("c1", "get_incident", "{incident_id: x"),), 1, 1)
    r, _ = run([bad, text_reply(answer_text())])
    assert r.steps[1].error == "arguments are not JSON"


class FakeWriter:
    """An `agent_writer` connection: records each insert (table, values)."""

    def __init__(self) -> None:
        self.inserted: list[tuple[str, list[Any]]] = []
        self.transactions = 0

    def transaction(self) -> Any:
        self.transactions += 1
        return nullcontext()

    def execute(self, query: Any, params: list[Any]) -> None:
        self.inserted.append((query.as_string().split('"')[1], params))


def test_store_inserts_the_run_then_its_steps_in_one_transaction() -> None:
    r, _ = run([tool_reply("get_incident", incident_id=INCIDENT), text_reply(answer_text())])
    db = FakeWriter()
    store(db, r)
    assert db.transactions == 1
    assert [t for t, _ in db.inserted] == [
        "agent_runs",
        "agent_steps",
        "agent_steps",
        "agent_steps",
    ]
    run_values = dict(zip(agent_run._RUN_COLUMNS, db.inserted[0][1], strict=True))
    assert run_values["status"] == ANSWERED and isinstance(run_values["answer"], Jsonb)
    assert all(values[0] == r.run_id for _, values in db.inserted[1:])
