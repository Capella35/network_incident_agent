"""The agent's switch (guardrail C2): off by default; no key, no model or an unknown provider
means no provider settings, so no client and no call."""

from __future__ import annotations

import pytest

from agent.config import AgentConfig, AgentDisabled, llm_settings, load_config

ENV = {"LLM_PROVIDER": "groq", "LLM_MODEL": "model-a", "LLM_API_KEY": "fake-key"}


def enabled() -> AgentConfig:
    return load_config().model_copy(update={"enabled": True})


def test_the_agent_is_off_by_default() -> None:
    with pytest.raises(AgentDisabled, match="off"):
        llm_settings(load_config(), ENV)


@pytest.mark.parametrize(
    ("missing", "reason"),
    [("LLM_API_KEY", "no LLM_API_KEY"), ("LLM_MODEL", "no LLM_MODEL"), ("LLM_PROVIDER", "one of")],
)
def test_no_key_model_or_provider_means_no_settings(missing: str, reason: str) -> None:
    with pytest.raises(AgentDisabled, match=reason):
        llm_settings(enabled(), {k: v for k, v in ENV.items() if k != missing})


def test_settings_keep_the_key_out_of_repr() -> None:
    got = llm_settings(enabled(), ENV)
    assert (got.provider, got.model) == ("groq", "model-a")
    assert got.fallback_model == load_config().fallback_model  # from agent.yaml, not the env
    assert ENV["LLM_API_KEY"] not in repr(got)


def test_the_shipped_config_keeps_the_guardrail_defaults() -> None:
    cfg = load_config()
    assert not cfg.enabled  # C2
    assert (cfg.caps.llm_calls_per_run, cfg.caps.tokens_per_run) == (40, 60_000)  # C3 (lowered)
    # C5: below the account's free-tier limits (30 requests and 8K tokens a minute)
    assert (cfg.rate_limit.requests_per_minute, cfg.rate_limit.tokens_per_minute) < (30, 8_000)
    assert cfg.rate_limit.retries <= 3
    assert cfg.caps.tool_calls_per_question == 8  # C4
