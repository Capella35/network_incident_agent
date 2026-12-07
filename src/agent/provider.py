"""The LLM behind the ops agent (milestone 5, step B; guardrails C3, C5, C6, P6).

`Provider` is the swappable interface, implemented with each official SDK and native function
calling (the SDK's own retries off: `Llm` owns them): `GroqProvider` (Chat Completions) and
`OpenAIProvider` (the Responses API, which keeps reasoning on while the model calls tools; no
response is stored at OpenAI: `store=False`). `LLM_PROVIDER` picks one per deployment; a run
never switches provider (Rule 11). `Llm` wraps every call:
- C3: per-run caps on calls and tokens; at a cap it refuses and says so (`CallFailed`);
- C5: a client-side limiter (requests and tokens per minute, below the account's limits) and
  at most `retries` retries on a rate limit or an unavailable provider, backing off; then it
  switches **once** to the fallback model on the **same provider**, if one is configured, with
  the same messages (DECISIONS 2026-12-06), and after that fails it gives up: no other
  provider, ever;
- C6: one `Attempt` per call (model, outcome or retry/fallback reason, tokens), for the trace.
Nothing here logs or returns the key; a provider error is reported by its type and status only.
"""

from __future__ import annotations

import time
from collections import deque
from collections.abc import Callable, Sequence
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import Any, Protocol

import groq
import openai

from agent.config import AgentConfig, LlmSettings

Messages = Sequence[dict[str, Any]]


@dataclass(frozen=True)
class ToolCall:
    call_id: str
    name: str
    arguments: str  # JSON text, as the model wrote it


@dataclass(frozen=True)
class Reply:
    text: str | None
    reasoning: str | None
    tool_calls: tuple[ToolCall, ...]
    tokens_in: int
    tokens_out: int


class Retryable(Exception):
    """A rate limit or an unavailable provider: worth a retry after a pause."""

    def __init__(self, reason: str, retry_after: float | None = None) -> None:
        super().__init__(reason)
        self.reason, self.retry_after = reason, retry_after


class ProviderError(Exception):
    """A refusal that a retry will not fix (authentication, a bad request)."""


class Provider(Protocol):
    def complete(self, model: str, messages: Messages, tools: Sequence[dict[str, Any]]) -> Reply:
        """One model call; raises `Retryable` or `ProviderError`."""
        ...


def _retry_after(exc: groq.APIStatusError | openai.APIStatusError) -> float | None:
    try:
        return float(exc.response.headers.get("retry-after", ""))
    except ValueError:
        return None


def _code(exc: groq.APIStatusError | openai.APIStatusError) -> str | None:
    """The error code in the provider's error body (`{"error": {"code": ...}}`), if any."""
    body = exc.body
    error = body.get("error") if isinstance(body, dict) else None
    return error.get("code") if isinstance(error, dict) else None


class GroqProvider:
    def __init__(self, api_key: str, timeout_s: float = 60.0) -> None:
        self._client = groq.Groq(api_key=api_key, max_retries=0, timeout=timeout_s)

    def complete(self, model: str, messages: Messages, tools: Sequence[dict[str, Any]]) -> Reply:
        try:
            # Our messages and tools are the SDK's TypedDict shapes, built as plain dicts.
            resp = self._client.chat.completions.create(  # type: ignore[call-overload]
                model=model,
                messages=list(messages),
                tools=list(tools),
                tool_choice="auto",
            )
        except groq.RateLimitError as exc:
            raise Retryable("rate limited (429)", _retry_after(exc)) from None
        except (groq.InternalServerError, groq.APIConnectionError) as exc:
            raise Retryable(f"unavailable ({type(exc).__name__})") from None
        except groq.BadRequestError as exc:
            if _code(exc) == "tool_use_failed":  # the model wrote an unparsable tool call
                raise Retryable("malformed tool call (400 tool_use_failed)") from None
            raise ProviderError(f"{type(exc).__name__} ({exc.status_code})") from None
        except groq.APIStatusError as exc:
            raise ProviderError(f"{type(exc).__name__} ({exc.status_code})") from None
        msg = resp.choices[0].message
        calls = tuple(
            ToolCall(c.id, c.function.name, c.function.arguments) for c in msg.tool_calls or ()
        )
        usage = resp.usage
        return Reply(
            text=msg.content,
            reasoning=msg.reasoning,
            tool_calls=calls,
            tokens_in=usage.prompt_tokens if usage else 0,
            tokens_out=usage.completion_tokens if usage else 0,
        )


def _responses_input(messages: Messages) -> tuple[str, list[dict[str, Any]]]:
    """Chat-style `messages` (the loop's) as the Responses API's instructions and input items."""
    instructions, items = [], []
    for m in messages:
        if m["role"] == "system":
            instructions.append(m["content"])
        elif m["role"] == "tool":
            items.append(
                {
                    "type": "function_call_output",
                    "call_id": m["tool_call_id"],
                    "output": m["content"],
                }
            )
        else:
            if m.get("content"):
                items.append({"role": m["role"], "content": m["content"]})
            items += [
                {
                    "type": "function_call",
                    "call_id": c["id"],
                    "name": c["function"]["name"],
                    "arguments": c["function"]["arguments"],
                }
                for c in m.get("tool_calls", ())
            ]
    return "\n\n".join(instructions), items


def _responses_tools(tools: Sequence[dict[str, Any]]) -> list[dict[str, Any]]:
    """Chat Completions tool specs as the Responses API's (flat, not strict)."""
    return [{"type": "function", **t["function"], "strict": False} for t in tools]


class OpenAIProvider:
    def __init__(self, api_key: str, timeout_s: float = 60.0) -> None:
        self._client = openai.OpenAI(api_key=api_key, max_retries=0, timeout=timeout_s)

    def complete(self, model: str, messages: Messages, tools: Sequence[dict[str, Any]]) -> Reply:
        instructions, items = _responses_input(messages)
        try:
            # Our items and tools are the SDK's TypedDict shapes, built as plain dicts.
            resp = self._client.responses.create(
                model=model,
                instructions=instructions,
                input=items,  # type: ignore[arg-type]
                tools=_responses_tools(tools),  # type: ignore[arg-type]
                parallel_tool_calls=False,  # the loop runs one tool call per step
                store=False,
            )
        except openai.RateLimitError as exc:
            if _code(exc) == "insufficient_quota":  # the prepaid credit is spent: stop (C1)
                raise ProviderError("out of credit (429 insufficient_quota)") from None
            raise Retryable("rate limited (429)", _retry_after(exc)) from None
        except (openai.InternalServerError, openai.APIConnectionError) as exc:
            raise Retryable(f"unavailable ({type(exc).__name__})") from None
        except openai.APIStatusError as exc:
            raise ProviderError(f"{type(exc).__name__} ({exc.status_code})") from None
        calls = tuple(
            ToolCall(o.call_id, o.name, o.arguments)
            for o in resp.output
            if o.type == "function_call"
        )
        usage = resp.usage
        return Reply(
            text=resp.output_text or None,
            reasoning=None,  # summaries are opt-in at OpenAI; the trace keeps the calls
            tool_calls=calls,
            tokens_in=usage.input_tokens if usage else 0,
            tokens_out=usage.output_tokens if usage else 0,
        )


def provider_for(settings: LlmSettings) -> Provider:
    """The provider `settings` name (`config.PROVIDERS`)."""
    if settings.provider == "openai":
        return OpenAIProvider(settings.api_key)
    return GroqProvider(settings.api_key)


@dataclass(frozen=True)
class Attempt:
    """One call, as the trace records it (C6)."""

    at: datetime
    model: str
    outcome: str  # "ok", or why it was retried, switched or given up
    tokens_in: int = 0
    tokens_out: int = 0
    reasoning: str | None = None


class CallFailed(Exception):
    """No reply: a cap reached, retries exhausted, or a refusal. `attempts` holds every call."""

    def __init__(self, reason: str, attempts: list[Attempt]) -> None:
        super().__init__(reason)
        self.reason, self.attempts = reason, attempts


@dataclass
class Clock:
    """Time, injectable in tests: a monotonic clock, a pause, and the wall clock."""

    monotonic: Callable[[], float] = time.monotonic
    sleep: Callable[[float], None] = time.sleep
    now: Callable[[], datetime] = field(default=lambda: datetime.now(UTC))


class Llm:
    """Every LLM call of one run (one investigation)."""

    def __init__(
        self,
        provider: Provider,
        settings: LlmSettings,
        cfg: AgentConfig,
        clock: Clock | None = None,
    ) -> None:
        self._provider, self._cfg, self._clock = provider, cfg, clock or Clock()
        self.provider_name = settings.provider
        self._models = [m for m in (settings.model, settings.fallback_model) if m]
        self.calls = self.tokens_in = self.tokens_out = 0
        self._sent: deque[tuple[float, int]] = deque()  # (when, tokens) of the last minute

    def now(self) -> datetime:
        return self._clock.now()

    @property
    def model(self) -> str:
        """The model calls go to now (the fallback's once switched)."""
        return self._models[0]

    def complete(
        self, messages: Messages, tools: Sequence[dict[str, Any]]
    ) -> tuple[Reply, list[Attempt]]:
        attempts: list[Attempt] = []
        while True:
            reason = self._try_model(messages, tools, attempts)
            if isinstance(reason, Reply):
                return reason, attempts
            if len(self._models) == 1:
                raise CallFailed(reason, attempts)
            gave_up = self._models.pop(0)
            attempts.append(Attempt(self._clock.now(), self.model, f"fallback: {gave_up} {reason}"))

    def _try_model(
        self, messages: Messages, tools: Sequence[dict[str, Any]], attempts: list[Attempt]
    ) -> Reply | str:
        """A reply from the current model, or why it gave up after its retries."""
        rl = self._cfg.rate_limit
        for retry in range(rl.retries + 1):
            self._check_caps(attempts)
            self._wait()
            self.calls += 1
            try:
                reply = self._provider.complete(self.model, messages, tools)
            except Retryable as exc:
                pause = exc.retry_after or rl.backoff_seconds * 2**retry
                if pause > rl.max_wait_seconds:
                    attempts.append(
                        Attempt(self._clock.now(), self.model, f"gave up: {exc.reason}")
                    )
                    return f"{exc.reason}; the provider asks to wait {pause:.0f} s (a daily limit?)"
                attempts.append(Attempt(self._clock.now(), self.model, f"retry: {exc.reason}"))
                if retry == rl.retries:
                    return f"gave up after {rl.retries} retries: {exc.reason}"
                self._clock.sleep(pause)
                continue
            except ProviderError as exc:
                attempts.append(Attempt(self._clock.now(), self.model, f"failed: {exc}"))
                raise CallFailed(f"the provider refused: {exc}", attempts) from None
            self._account(reply)
            attempts.append(
                Attempt(
                    self._clock.now(),
                    self.model,
                    "ok",
                    reply.tokens_in,
                    reply.tokens_out,
                    reply.reasoning,
                )
            )
            return reply
        raise AssertionError("unreachable")  # pragma: no cover

    def _check_caps(self, attempts: list[Attempt]) -> None:
        caps = self._cfg.caps
        if self.calls >= caps.llm_calls_per_run:
            raise CallFailed(f"call cap reached ({caps.llm_calls_per_run} per run)", attempts)
        if self.tokens_in + self.tokens_out >= caps.tokens_per_run:
            raise CallFailed(f"token cap reached ({caps.tokens_per_run} per run)", attempts)

    def _wait(self) -> None:
        """Pause until a call fits the per-minute request and token limits."""
        rl = self._cfg.rate_limit
        while True:
            now = self._clock.monotonic()
            while self._sent and self._sent[0][0] <= now - 60:
                self._sent.popleft()
            used = sum(tokens for _, tokens in self._sent)
            if len(self._sent) < rl.requests_per_minute and used < rl.tokens_per_minute:
                self._sent.append((now, 0))
                return
            self._clock.sleep(self._sent[0][0] + 60 - now)

    def _account(self, reply: Reply) -> None:
        self.tokens_in += reply.tokens_in
        self.tokens_out += reply.tokens_out
        when, _ = self._sent.pop()
        self._sent.append((when, reply.tokens_in + reply.tokens_out))
