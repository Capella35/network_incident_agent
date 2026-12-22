"""The call wrapper (milestone 5, step B; guardrails C3, C5, C6, P6), with a scripted model and a
fake clock: retries with backoff, the per-run caps, the per-minute limiter, and refusals that are
never retried."""

from __future__ import annotations

from types import SimpleNamespace
from typing import Any

import httpx2
import openai
import pytest

from agent.config import AgentConfig, LlmSettings, load_config
from agent.provider import (
    Breaker,
    CallFailed,
    Llm,
    OpenAIProvider,
    ProviderError,
    Retryable,
    ToolCall,
    _responses_input,
    _responses_tools,
    provider_for,
)
from tests.agent.conftest import FakeClock, ScriptedProvider, text_reply

PRIMARY = "model-a"
RATE_LIMITED = Retryable("rate limited (429)")


def settings() -> LlmSettings:
    return LlmSettings("openai", PRIMARY, "fake-key")


def cfg(**rate: Any) -> AgentConfig:
    base = load_config()
    return base.model_copy(update={"rate_limit": base.rate_limit.model_copy(update=rate)})


def llm(
    script: list[Any], *, config: AgentConfig | None = None
) -> tuple[Llm, ScriptedProvider, FakeClock]:
    provider, clock = ScriptedProvider(script), FakeClock()
    return Llm(provider, settings(), config or cfg(), clock), provider, clock  # type: ignore[arg-type]


def test_a_reply_is_counted_and_traced() -> None:
    wrapper, _, _ = llm([text_reply("hi", tokens=7)])
    reply, attempts = wrapper.complete([], [])
    assert reply.text == "hi"
    assert (wrapper.calls, wrapper.tokens_in, wrapper.tokens_out) == (1, 7, 7)
    assert [(a.model, a.outcome, a.tokens_in) for a in attempts] == [(PRIMARY, "ok", 7)]


def test_a_429_backs_off_and_retries_then_succeeds() -> None:
    wrapper, provider, clock = llm(
        [RATE_LIMITED, Retryable("x", retry_after=9.0), text_reply("ok")]
    )
    _, attempts = wrapper.complete([], [])
    assert clock.pauses == [2.0, 9.0]  # backoff, then the provider's own retry-after
    assert [a.outcome for a in attempts] == ["retry: rate limited (429)", "retry: x", "ok"]
    assert provider.models == [PRIMARY] * 3


def test_retries_exhausted_fail_and_call_nothing_else() -> None:
    wrapper, provider, clock = llm([RATE_LIMITED] * 4)
    with pytest.raises(CallFailed, match="gave up after 3 retries") as failed:
        wrapper.complete([], [])
    assert provider.models == [PRIMARY] * 4  # 1 call + 3 retries (C5), no other model
    assert clock.pauses == [2.0, 4.0, 8.0]
    assert len(failed.value.attempts) == 4


def test_a_refusal_is_not_retried_or_routed() -> None:
    wrapper, provider, _ = llm([ProviderError("AuthenticationError (401)")])
    with pytest.raises(CallFailed, match="refused: AuthenticationError"):
        wrapper.complete([], [])
    assert provider.models == [PRIMARY]


def test_the_call_cap_refuses_further_calls_and_says_so() -> None:
    base = load_config()
    capped = base.model_copy(update={"caps": base.caps.model_copy(update={"llm_calls_per_run": 2})})
    wrapper, provider, _ = llm([text_reply("a"), text_reply("b")], config=capped)
    wrapper.complete([], [])
    wrapper.complete([], [])
    with pytest.raises(CallFailed, match=r"call cap reached \(2 per run\)"):
        wrapper.complete([], [])
    assert len(provider.models) == 2


def test_the_token_cap_refuses_further_calls() -> None:
    base = load_config()
    capped = base.model_copy(update={"caps": base.caps.model_copy(update={"tokens_per_run": 30})})
    wrapper, _, _ = llm([text_reply("a", tokens=15)], config=capped)
    wrapper.complete([], [])
    with pytest.raises(CallFailed, match="token cap reached"):
        wrapper.complete([], [])


def test_the_limiter_waits_for_the_per_minute_budget() -> None:
    wrapper, _, clock = llm(
        [text_reply("a", tokens=10)] * 3,
        config=cfg(requests_per_minute=2, tokens_per_minute=10_000),
    )
    for _ in range(3):
        wrapper.complete([], [])
    assert clock.pauses == [60.0]  # the third request waits for the first to leave the minute


def test_the_limiter_waits_when_the_minutes_tokens_are_spent() -> None:
    wrapper, _, clock = llm(
        [text_reply("a", tokens=50)] * 2, config=cfg(requests_per_minute=100, tokens_per_minute=100)
    )
    wrapper.complete([], [])
    wrapper.complete([], [])
    assert clock.pauses == [60.0]


def test_with_several_workers_each_takes_its_share_of_the_rate() -> None:
    """C5 with Milestone 7's workers: 3 workers on a 6-requests-a-minute account get 2 each."""
    provider, clock = ScriptedProvider([text_reply("a", tokens=10)] * 3), FakeClock()
    three = LlmSettings("openai", PRIMARY, "fake-key", workers=3)
    config = cfg(requests_per_minute=6, tokens_per_minute=10_000)
    wrapper = Llm(provider, three, config, clock)  # type: ignore[arg-type]
    for _ in range(3):
        wrapper.complete([], [])
    assert clock.pauses == [60.0]  # the third request is over this worker's 2 a minute


def test_a_long_retry_after_gives_up_at_once_instead_of_waiting() -> None:
    wrapper, provider, clock = llm([Retryable("rate limited (429)", retry_after=3600.0)])
    with pytest.raises(CallFailed, match="asks to wait 3600 s"):
        wrapper.complete([], [])
    assert clock.pauses == [] and provider.models == [PRIMARY]


# --- Circuit breaker (DECISIONS 2026-12-22) -------------------------------------------------

BREAKER = load_config().circuit_breaker  # 3 failures, 5 min


def test_the_breaker_opens_after_failures_in_a_row_and_lets_one_run_through_after_the_pause() -> (
    None
):
    clock = FakeClock()
    breaker = Breaker(BREAKER, clock)  # type: ignore[arg-type]
    breaker.record(ok=False)
    breaker.record(ok=False)
    assert breaker.paused_for() == 0  # 2 of 3
    breaker.record(ok=False)
    assert breaker.paused_for() == 300
    clock.sleep(300)
    assert breaker.paused_for() == 0  # one run may try again
    breaker.record(ok=False)
    assert breaker.paused_for() == 300  # it failed: open again at once
    clock.sleep(300)
    breaker.record(ok=True)
    breaker.record(ok=False)
    assert breaker.paused_for() == 0  # a success starts the count again


def test_the_wrapper_tells_the_breaker_provider_failures_but_not_caps() -> None:
    def run(script: list[Any], config: AgentConfig | None = None) -> Breaker:
        clock = FakeClock()
        breaker = Breaker(BREAKER.model_copy(update={"failures": 1}), clock)  # type: ignore[arg-type]
        llm = Llm(ScriptedProvider(script), settings(), config or cfg(), clock, breaker=breaker)  # type: ignore[arg-type]
        with pytest.raises(CallFailed):
            llm.complete([], [])
        return breaker

    assert run([RATE_LIMITED] * 4).paused_for() > 0  # retries used up
    assert run([ProviderError("AuthenticationError (401)")]).paused_for() > 0  # a refusal
    base = load_config()
    capped = base.model_copy(update={"caps": base.caps.model_copy(update={"llm_calls_per_run": 1})})
    clock = FakeClock()
    breaker = Breaker(BREAKER.model_copy(update={"failures": 1}), clock)  # type: ignore[arg-type]
    llm = Llm(ScriptedProvider([text_reply("a")]), settings(), capped, clock, breaker=breaker)  # type: ignore[arg-type]
    llm.complete([], [])
    with pytest.raises(CallFailed, match="call cap"):
        llm.complete([], [])
    assert breaker.paused_for() == 0  # a C3 cap is the budget working, not the provider failing


# --- OpenAI (Responses API) -----------------------------------------------------------------

CHAT = [
    {"role": "system", "content": "card"},
    {"role": "user", "content": "why?"},
    {"role": "assistant", "content": "", "tool_calls": [
        {"id": "c1", "type": "function", "function": {"name": "get_incident", "arguments": "{}"}},
    ]},
    {"role": "tool", "tool_call_id": "c1", "content": "{\"x\":1}"},
    {"role": "user", "content": "fix it"},
]  # fmt: skip
SPEC = [{"type": "function", "function": {"name": "t", "description": "d", "parameters": {}}}]


def test_the_loops_messages_become_responses_input() -> None:
    instructions, items = _responses_input(CHAT)
    assert instructions == "card"
    assert items == [
        {"role": "user", "content": "why?"},
        {"type": "function_call", "call_id": "c1", "name": "get_incident", "arguments": "{}"},
        {"type": "function_call_output", "call_id": "c1", "output": "{\"x\":1}"},
        {"role": "user", "content": "fix it"},
    ]  # fmt: skip
    assert _responses_tools(SPEC) == [
        {"type": "function", "name": "t", "description": "d", "parameters": {}, "strict": False}
    ]


def test_an_openai_reply_has_its_tool_calls_text_and_tokens(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    provider, sent = OpenAIProvider("fake-key"), {}
    call = SimpleNamespace(type="function_call", call_id="c2", name="list_alarms", arguments="{}")
    resp = SimpleNamespace(output=[SimpleNamespace(type="reasoning"), call], output_text="",
                           usage=SimpleNamespace(input_tokens=11, output_tokens=3))  # fmt: skip

    def create(**kw: Any) -> Any:
        sent.update(kw)
        return resp

    monkeypatch.setattr(provider._client.responses, "create", create)
    reply = provider.complete("m", CHAT, SPEC)
    assert reply.tool_calls == (ToolCall("c2", "list_alarms", "{}"),) and reply.text is None
    assert (reply.tokens_in, reply.tokens_out) == (11, 3)
    assert sent["store"] is False and sent["parallel_tool_calls"] is False  # nothing kept there


def _openai_error(cls: type[openai.APIStatusError], status: int, body: object = None) -> Any:
    request = httpx2.Request("POST", "https://api.openai.test/v1/responses")
    response = httpx2.Response(status, request=request)
    return cls("refused, key fake-key", response=response, body=body)


@pytest.mark.parametrize(
    ("error", "expected", "text"),
    [
        (_openai_error(openai.RateLimitError, 429), Retryable, "rate limited"),
        (_openai_error(openai.RateLimitError, 429, {"error": {"code": "insufficient_quota"}}),
         ProviderError, "out of credit"),
        (_openai_error(openai.InternalServerError, 500), Retryable, "unavailable"),
        (_openai_error(openai.AuthenticationError, 401), ProviderError, "(401)"),
    ],
)  # fmt: skip
def test_openai_errors_map_and_spent_credit_is_never_retried(
    monkeypatch: pytest.MonkeyPatch, error: Exception, expected: type[Exception], text: str
) -> None:
    provider = OpenAIProvider("fake-key")

    def boom(**_: Any) -> Any:
        raise error

    monkeypatch.setattr(provider._client.responses, "create", boom)
    with pytest.raises(expected) as raised:
        provider.complete("m", [], [])
    assert text in str(raised.value) and "fake-key" not in str(raised.value)  # P6


def test_provider_for_picks_the_configured_provider() -> None:
    assert isinstance(provider_for(LlmSettings("openai", "m", "k")), OpenAIProvider)
