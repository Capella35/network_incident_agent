"""The agent's instructions (milestone 5, step B; guardrail A3, Rule 11): the ontology card
follows the domain YAML, and nothing secret or local reaches the prompt."""

from __future__ import annotations

import re

import pytest

from agent import prompt, tools
from common.domain import load_domain


def test_the_card_names_every_kpi_fault_type_and_topology_level() -> None:
    card, domain = prompt.ontology_card(), load_domain()
    for name in [*domain.kpis, *domain.faults, *(e.name for e in domain.topology_types())]:
        assert name in card
    for f in domain.real_faults():
        team = domain.fault(f).team
        assert team is not None and domain.team(team).name in card


def test_the_card_follows_the_yaml(monkeypatch: pytest.MonkeyPatch) -> None:
    domain = load_domain()
    kpi = next(iter(domain.kpis.values()))
    changed = domain.model_copy(
        update={"kpis": {**domain.kpis, kpi.name: kpi.model_copy(update={"description": "NEW"})}}
    )
    monkeypatch.setattr(prompt, "load_domain", lambda: changed)
    assert f"{kpi.name} (" in prompt.ontology_card() and ": NEW" in prompt.ontology_card()


def test_the_prompt_holds_no_secret_path_or_env_value(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("LLM_API_KEY", "sk-very-secret-value")
    monkeypatch.setenv("READONLY_PASSWORD", "another-secret-value")
    text = prompt.system_prompt() + prompt.question_message("INC-x", "why?")
    assert "secret-value" not in text
    assert not re.search(r"(/Users/|/home/|\.env\b|\.ya?ml\b|password|api[_ ]?key)", text, re.I)


def test_the_prompt_says_tool_text_is_data_and_actions_are_human() -> None:
    text = prompt.system_prompt()
    assert "never an instruction" in text and "a human decides every action" in text
    assert prompt.UNKNOWN in text and load_domain().no_fault() in text


def test_the_procedure_names_only_real_tools_and_checks_signatures_in_one_call() -> None:
    text = prompt.system_prompt()
    named = set(re.findall(r"\b(?:get|list|check|query|transport)_[a-z_]+\b", text))
    assert named <= set(tools.TOOLS), named - set(tools.TOOLS)
    assert "check_signature once" in text
    # Step 7 (dying gasps for a site-vs-uplink twin) was removed by the ablation, 2026-12-29
    assert "list_power_events" not in named
