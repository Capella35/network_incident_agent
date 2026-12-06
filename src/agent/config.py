"""The ops agent's settings (`agent.yaml`) and the switch that keeps it off (guardrail C2).

`llm_settings` is the one way to get what a provider client needs: it refuses unless the agent
is enabled in `agent.yaml` and `LLM_API_KEY` is set, so with either missing no client can be
built and no call made. The key is kept out of `repr()` (P6).
"""

from __future__ import annotations

import os
from collections.abc import Mapping
from dataclasses import dataclass, field
from datetime import timedelta
from pathlib import Path

from pydantic import Field, PositiveFloat, PositiveInt

from common.domain.loader import FrozenModel, read_config

CONFIG = Path(__file__).with_name("agent.yaml")
PROVIDERS = frozenset({"groq"})  # the implementations `agent` has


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
    enabled: bool
    fallback_model: str | None
    caps: Caps
    rate_limit: RateLimit
    tools: ToolLimits


def load_config(path: Path = CONFIG) -> AgentConfig:
    return read_config(AgentConfig, path)


class AgentDisabled(RuntimeError):
    """The agent may not call a model; the message says why (shown to the operator)."""


@dataclass(frozen=True)
class LlmSettings:
    provider: str
    model: str
    fallback_model: str | None
    api_key: str = field(repr=False)


def llm_settings(cfg: AgentConfig, env: Mapping[str, str] | None = None) -> LlmSettings:
    """The provider settings, from the environment. Raises `AgentDisabled` if the agent is off
    in `agent.yaml`, `LLM_API_KEY` or `LLM_MODEL` is empty, or the provider is not one `agent`
    implements."""
    env = os.environ if env is None else env
    if not cfg.enabled:
        raise AgentDisabled("the ops agent is off (agent.yaml: enabled: false)")
    key, model = env.get("LLM_API_KEY", ""), env.get("LLM_MODEL", "")
    if not key:
        raise AgentDisabled("the ops agent has no LLM_API_KEY")
    if not model:
        raise AgentDisabled("the ops agent has no LLM_MODEL")
    provider = env.get("LLM_PROVIDER", "")
    if provider not in PROVIDERS:
        raise AgentDisabled(f"LLM_PROVIDER must be one of {sorted(PROVIDERS)}")
    return LlmSettings(provider, model, cfg.fallback_model, key)
