"""The agent's switch (guardrail C2): off by default; no key, no model or an unknown provider
means no provider settings, so no client and no call."""

from __future__ import annotations

from datetime import timedelta

import pytest

from agent.config import AgentDisabled, llm_settings, load_config

ENV = {
    "AGENT_ENABLED": "true",
    "LLM_PROVIDER": "openai",
    "LLM_MODEL": "model-a",
    "LLM_API_KEY": "fake-key",
}


@pytest.mark.parametrize("switch", [None, "", "false", "1", "yes"])
def test_the_agent_is_off_unless_switched_on(switch: str | None) -> None:
    env = {k: v for k, v in ENV.items() if k != "AGENT_ENABLED"}
    if switch is not None:
        env["AGENT_ENABLED"] = switch
    with pytest.raises(AgentDisabled, match="off"):
        llm_settings(load_config(), env)


@pytest.mark.parametrize(
    ("missing", "reason"),
    [("LLM_API_KEY", "no LLM_API_KEY"), ("LLM_MODEL", "no LLM_MODEL"), ("LLM_PROVIDER", "one of")],
)
def test_no_key_model_or_provider_means_no_settings(missing: str, reason: str) -> None:
    with pytest.raises(AgentDisabled, match=reason):
        llm_settings(load_config(), {k: v for k, v in ENV.items() if k != missing})


def test_workers_default_to_one_and_must_be_a_whole_number() -> None:
    assert llm_settings(load_config(), ENV).workers == 1
    assert llm_settings(load_config(), {**ENV, "AGENT_WORKERS": "3"}).workers == 3
    for bad in ("0", "-1", "two", "1.5"):
        with pytest.raises(AgentDisabled, match="AGENT_WORKERS"):
            llm_settings(load_config(), {**ENV, "AGENT_WORKERS": bad})


def test_settings_keep_the_key_out_of_repr() -> None:
    got = llm_settings(load_config(), ENV)
    assert (got.provider, got.model) == ("openai", "model-a")
    assert ENV["LLM_API_KEY"] not in repr(got)


def test_the_shipped_config_keeps_the_guardrail_defaults() -> None:
    cfg = load_config()
    assert (cfg.caps.llm_calls_per_run, cfg.caps.tokens_per_run) == (40, 60_000)  # C3 (lowered)
    # C5: far below the account's per-minute limits (5,000 requests, 2,000,000 tokens), a brake
    assert cfg.rate_limit.requests_per_minute <= 60
    assert cfg.rate_limit.tokens_per_minute <= 120_000
    assert cfg.rate_limit.retries <= 3
    assert cfg.caps.tool_calls_per_question == 8  # C4
    assert cfg.cache.max_age == timedelta(hours=24)  # the answer cache (DECISIONS 2026-12-22)
