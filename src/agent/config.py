"""The ops agent's settings (`agent.yaml`) and the switch that keeps it off (guardrail C2).

`llm_settings` is the one way to get what a provider client needs: it refuses unless the
environment turns the agent on (`AGENT_ENABLED=true`, off when unset) and sets `LLM_API_KEY`, so
with either missing no client can be built and no call made. It also reads `AGENT_WORKERS`, how
many agent workers may run at once (1 unless set): each worker's limiter takes that share of
the rate (C5, Milestone 7). The switch lives in the env file
beside the key, so turning the agent on needs no code change (DECISIONS 2026-12-06). The key is
kept out of `repr()` (P6).
"""

from __future__ import annotations

import os
from collections.abc import Mapping
from dataclasses import dataclass, field
from datetime import timedelta
from functools import cache
from pathlib import Path

from pydantic import Field, PositiveFloat, PositiveInt

from common.domain.loader import FrozenModel, read_config

CONFIG = Path(__file__).with_name("agent.yaml")
PROVIDERS = frozenset({"openai"})  # the implementations `agent` has (`provider_for`)


class Caps(FrozenModel):
    llm_calls_per_run: PositiveInt  # C3
    tokens_per_run: PositiveInt  # C3
    tool_calls_per_question: PositiveInt  # C4


class RateLimit(FrozenModel):
    """The client-side limiter and retries (C5)."""

    requests_per_minute: PositiveInt
    tokens_per_minute: PositiveInt
    retries: int = Field(ge=0, le=3)  # C5: at most 3, no tight loop
    backoff_seconds: PositiveFloat
    max_wait_seconds: PositiveFloat  # a longer pause asked for (a daily limit): give up instead


class CircuitBreaker(FrozenModel):
    """Pause the agent after provider failures in a row (`provider.Breaker`)."""

    failures: PositiveInt
    pause_minutes: PositiveInt

    @property
    def pause(self) -> timedelta:
        return timedelta(minutes=self.pause_minutes)


class Worker(FrozenModel):
    """The agent worker's loop (`agent.worker`)."""

    poll_seconds: PositiveFloat
    heartbeat_seconds: PositiveFloat

    @property
    def stale_after(self) -> timedelta:
        """No heartbeat for this long: the worker is down."""
        return timedelta(seconds=3 * self.heartbeat_seconds)


class Cache(FrozenModel):
    """How long a verified draft is reused instead of a new LLM run (`service.reusable`)."""

    max_age_hours: PositiveInt

    @property
    def max_age(self) -> timedelta:
        return timedelta(hours=self.max_age_hours)


class ToolLimits(FrozenModel):
    """Parameter bounds every tool enforces (A2)."""

    max_span_hours: PositiveInt
    max_nodes: PositiveInt
    max_depth: PositiveInt
    max_rows: PositiveInt

    @property
    def max_span(self) -> timedelta:
        return timedelta(hours=self.max_span_hours)


class AgentConfig(FrozenModel):
    caps: Caps
    rate_limit: RateLimit
    circuit_breaker: CircuitBreaker
    worker: Worker
    cache: Cache
    tools: ToolLimits


@cache
def load_config(path: Path = CONFIG) -> AgentConfig:
    """`agent.yaml`, read once per process (the console calls it on every page run)."""
    return read_config(AgentConfig, path)


class AgentDisabled(RuntimeError):
    """The agent may not call a model; the message says why (shown to the operator)."""


@dataclass(frozen=True)
class LlmSettings:
    provider: str
    model: str
    api_key: str = field(repr=False)
    workers: int = 1  # agent workers that may run at once: each gets 1/workers of the rate (C5)


def llm_settings(cfg: AgentConfig, env: Mapping[str, str] | None = None) -> LlmSettings:
    """The provider settings, from the environment. Raises `AgentDisabled` if the agent is off
    (`AGENT_ENABLED` is not `true`), `LLM_API_KEY` or `LLM_MODEL` is empty, or the provider is
    not one `agent` implements."""
    env = os.environ if env is None else env
    if env.get("AGENT_ENABLED", "").strip().lower() != "true":
        raise AgentDisabled("the ops agent is off (AGENT_ENABLED is not true)")
    key, model = env.get("LLM_API_KEY", ""), env.get("LLM_MODEL", "")
    if not key:
        raise AgentDisabled("the ops agent has no LLM_API_KEY")
    if not model:
        raise AgentDisabled("the ops agent has no LLM_MODEL")
    provider = env.get("LLM_PROVIDER", "")
    if provider not in PROVIDERS:
        raise AgentDisabled(f"LLM_PROVIDER must be one of {sorted(PROVIDERS)}")
    workers = env.get("AGENT_WORKERS", "1").strip()
    if not workers.isdigit() or int(workers) < 1:
        raise AgentDisabled("AGENT_WORKERS must be a whole number of at least 1")
    return LlmSettings(provider, model, key, int(workers))
