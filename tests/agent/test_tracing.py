"""`agent.tracing` (milestone 10, step 7a): off unless configured, run and tool spans nested
under one investigation, no key or header in any exported span (Rule 11), and a run unchanged
when Phoenix is down (C7)."""

from __future__ import annotations

import json
import time
from collections.abc import Iterator
from dataclasses import replace

import httpx2
import openai
import pytest
from opentelemetry.sdk.trace import ReadableSpan
from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter

from agent import tracing
from agent.provider import OpenAIProvider
from agent.run import RunRecord
from tests.agent.conftest import CHECK, INCIDENT, RIGHT, run, text_reply, tool_reply

LLM_KEY, PHOENIX_KEY = "sk-llm-key-never-traced", "phoenix-key-never-traced"
SCRIPT = (
    tool_reply("get_incident", incident_id=INCIDENT),
    tool_reply("check_signature", **CHECK),
    text_reply(RIGHT),
)
ENV = {tracing.ENDPOINT_ENV: "http://phoenix.test/v1/traces", tracing.KEY_ENV: PHOENIX_KEY}


@pytest.fixture(autouse=True)
def _off() -> Iterator[None]:
    yield
    tracing.stop()


def traced(env: dict[str, str] = ENV) -> InMemorySpanExporter:
    exporter = InMemorySpanExporter()
    assert tracing.start(env, exporter=exporter)
    return exporter


def finished(exporter: InMemorySpanExporter) -> tuple[ReadableSpan, ...]:
    tracing.stop()  # flushes the background processor
    return exporter.get_finished_spans()


@pytest.mark.parametrize(
    "env", [{}, {tracing.ENDPOINT_ENV: " "}, {tracing.ENDPOINT_ENV: "http://phoenix.test"}]
)
def test_tracing_is_off_without_an_endpoint_and_a_key(env: dict[str, str]) -> None:
    assert not tracing.start(env)
    record, _ = run(list(SCRIPT))  # spans are no-ops: nothing to export, no error
    assert record.status == "answered"


def test_a_run_is_one_span_with_its_tool_calls_nested() -> None:
    exporter = traced()
    record, _ = run(list(SCRIPT))
    spans = {s.name: s for s in finished(exporter)}
    root, tool = spans["investigate"], spans["get_incident"]
    assert tool.parent is not None and tool.parent.span_id == root.context.span_id
    assert dict(root.attributes or {}) == {
        "openinference.span.kind": "AGENT",
        "input.value": "why?",
        "agent.run_id": str(record.run_id),  # the Postgres call log's row
        "agent.incident_id": INCIDENT,
        "output.value": "answered",
        "agent.llm_calls": 3,
        "agent.tool_calls": 2,
    }
    attrs = dict(tool.attributes or {})
    assert (attrs["openinference.span.kind"], attrs["tool.name"]) == ("TOOL", "get_incident")
    assert json.loads(str(attrs["input.value"])) == {"incident_id": INCIDENT}
    assert json.loads(str(attrs["output.value"]))["incident_id"] == INCIDENT  # what the model got


RESPONSE = {
    "id": "resp_1", "object": "response", "created_at": 0, "model": "m", "status": "completed",
    "output": [{"type": "function_call", "id": "fc_1", "call_id": "c1", "name": "list_alarms",
                "arguments": "{}", "status": "completed"}],
    "usage": {"input_tokens": 11, "output_tokens": 3, "total_tokens": 14,
              "input_tokens_details": {"cached_tokens": 0},
              "output_tokens_details": {"reasoning_tokens": 0}},
    "parallel_tool_calls": False, "tool_choice": "auto", "tools": [],
}  # fmt: skip


def _provider(status: int) -> OpenAIProvider:
    """The real provider over a fake HTTP transport that answers `status`."""

    def answer(request: httpx2.Request) -> httpx2.Response:
        assert request.headers["authorization"] == f"Bearer {LLM_KEY}"  # the key was sent
        body = RESPONSE if status == 200 else {"error": {"message": "no", "code": None}}
        return httpx2.Response(status, json=body)

    provider = OpenAIProvider(LLM_KEY)
    provider._client = openai.OpenAI(
        api_key=LLM_KEY,
        max_retries=0,
        http_client=httpx2.Client(transport=httpx2.MockTransport(answer)),
    )
    return provider


def _everything(span: ReadableSpan) -> str:
    """All a span exports: name, attributes, events, resource."""
    return json.dumps(
        [
            span.name,
            dict(span.attributes or {}),
            [(e.name, dict(e.attributes or {})) for e in span.events],
            dict(span.resource.attributes),
        ],
        default=str,
    )


def test_no_key_or_header_reaches_an_exported_span() -> None:
    exporter = traced()
    chat = [{"role": "system", "content": "sys"}, {"role": "user", "content": "q"}]
    assert _provider(200).complete("m", chat, []).tool_calls[0].name == "list_alarms"
    with pytest.raises(Exception, match="401"):
        _provider(401).complete("m", chat, [])
    spans = finished(exporter)
    assert len(spans) == 2  # both calls are LLM spans, the refused one included
    assert dict(spans[0].attributes or {})["llm.token_count.prompt"] == 11
    for span in spans:
        text = _everything(span).lower()
        for secret in (LLM_KEY, PHOENIX_KEY, "authorization", "bearer"):
            assert secret.lower() not in text


def _comparable(r: RunRecord) -> RunRecord:
    return replace(r, run_id=None)  # type: ignore[arg-type]  # the only random field


def test_a_run_is_unchanged_and_not_slowed_when_phoenix_is_down(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    untraced, _ = run(list(SCRIPT))
    monkeypatch.setattr(tracing, "EXPORT_TIMEOUT_S", 0.5)
    down = {tracing.ENDPOINT_ENV: "http://127.0.0.1:9/v1/traces", tracing.KEY_ENV: PHOENIX_KEY}
    assert tracing.start(down)  # the real OTLP exporter, to a closed port
    began = time.monotonic()
    record, _ = run(list(SCRIPT))
    assert time.monotonic() - began < 1.0  # exported in the background, not in the run
    assert _comparable(record) == _comparable(untraced)
