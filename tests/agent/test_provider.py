"""The call wrapper (milestone 5, step B; guardrails C3, C5, C6, P6), with a scripted model and a
fake clock: retries with backoff, the one switch to the same provider's fallback model, the
per-run caps, the per-minute limiter, and refusals that are never retried."""

from __future__ import annotations

from typing import Any

import groq
import httpx
import pytest

from agent.config import AgentConfig, LlmSettings, load_config
from agent.provider import CallFailed, GroqProvider, Llm, ProviderError, Retryable
from tests.agent.conftest import FakeClock, ScriptedProvider, text_reply

PRIMARY, FALLBACK = "model-a", "model-b"
RATE_LIMITED = Retryable("rate limited (429)")


def settings(fallback: str | None = None) -> LlmSettings:
    return LlmSettings("groq", PRIMARY, fallback, "fake-key")


def cfg(**rate: Any) -> AgentConfig:
    base = load_config()
    return base.model_copy(update={"rate_limit": base.rate_limit.model_copy(update=rate)})


def llm(
    script: list[Any], *, fallback: str | None = None, config: AgentConfig | None = None
) -> tuple[Llm, ScriptedProvider, FakeClock]:
    provider, clock = ScriptedProvider(script), FakeClock()
    return Llm(provider, settings(fallback), config or cfg(), clock), provider, clock  # type: ignore[arg-type]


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


def test_retries_exhausted_without_a_fallback_fail_and_call_nothing_else() -> None:
    wrapper, provider, clock = llm([RATE_LIMITED] * 4)
    with pytest.raises(CallFailed, match="gave up after 3 retries") as failed:
        wrapper.complete([], [])
    assert provider.models == [PRIMARY] * 4  # 1 call + 3 retries (C5), no other model
    assert clock.pauses == [2.0, 4.0, 8.0]
    assert len(failed.value.attempts) == 4


def test_after_the_retries_it_switches_once_to_the_fallback_with_the_same_messages() -> None:
    wrapper, provider, _ = llm([RATE_LIMITED] * 4 + [text_reply("ok")], fallback=FALLBACK)
    messages = [{"role": "user", "content": "q"}]
    reply, attempts = wrapper.complete(messages, [])
    assert reply.text == "ok" and wrapper.model == FALLBACK
    assert provider.models == [PRIMARY] * 4 + [FALLBACK]
    assert provider.seen[-1] == provider.seen[0] == messages
    assert attempts[4].outcome.startswith(f"fallback: {PRIMARY} gave up after 3 retries")


def test_the_fallback_failing_too_ends_the_run() -> None:
    wrapper, provider, _ = llm([RATE_LIMITED] * 8, fallback=FALLBACK)
    with pytest.raises(CallFailed, match="gave up"):
        wrapper.complete([], [])
    assert provider.models == [PRIMARY] * 4 + [FALLBACK] * 4


def test_a_refusal_is_not_retried_or_routed() -> None:
    wrapper, provider, _ = llm([ProviderError("AuthenticationError (401)")], fallback=FALLBACK)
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


def _status_error(cls: type[groq.APIStatusError], status: int, headers: dict[str, str]) -> Any:
    request = httpx.Request("POST", "https://api.groq.test/v1/chat/completions")
    response = httpx.Response(status, headers=headers, request=request)
    return cls("refused, key fake-key", response=response, body=None)


@pytest.mark.parametrize(
    ("error", "expected", "text"),
    [
        (_status_error(groq.RateLimitError, 429, {"retry-after": "7"}), Retryable, "rate limited"),
        (_status_error(groq.InternalServerError, 503, {}), Retryable, "unavailable"),
        (_status_error(groq.AuthenticationError, 401, {}), ProviderError, "(401)"),
    ],
)
def test_groq_errors_map_to_retryable_or_refused_without_their_message(
    monkeypatch: pytest.MonkeyPatch, error: Exception, expected: type[Exception], text: str
) -> None:
    provider = GroqProvider("fake-key")

    def boom(**_: Any) -> Any:
        raise error

    monkeypatch.setattr(provider._client.chat.completions, "create", boom)
    with pytest.raises(expected) as raised:
        provider.complete("m", [], [])
    assert text in str(raised.value) and "fake-key" not in str(raised.value)  # P6
    if isinstance(error, groq.RateLimitError):
        assert isinstance(raised.value, Retryable) and raised.value.retry_after == 7.0


def test_a_long_retry_after_gives_up_at_once_instead_of_waiting() -> None:
    wrapper, provider, clock = llm([Retryable("rate limited (429)", retry_after=3600.0)])
    with pytest.raises(CallFailed, match="asks to wait 3600 s"):
        wrapper.complete([], [])
    assert clock.pauses == [] and provider.models == [PRIMARY]


def test_a_long_retry_after_still_switches_to_the_fallback() -> None:
    wrapper, provider, _ = llm(
        [Retryable("rate limited (429)", retry_after=3600.0), text_reply("ok")], fallback=FALLBACK
    )
    reply, _ = wrapper.complete([], [])
    assert reply.text == "ok" and provider.models == [PRIMARY, FALLBACK]
