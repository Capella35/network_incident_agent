"""The console's way into the agent (milestone 5, step C; specs/06-ops-agent.md §1; guardrails
C2, C6, A1, A5).

`ask` runs one capped investigation of one incident, because a logged-in operator asked: the
tools read over the page's `readonly` connection, and the finished run with its trace is stored
by `run.store` over an `agent_writer` connection opened for it alone (insert-only: it cannot
touch an incident). Every run is logged (C6). Nothing here, or anywhere in `agent`, reaches the
console's actions (`tests/test_import_boundaries.py`).
"""

from __future__ import annotations

import logging
from collections.abc import Mapping
from typing import Any

from agent.config import AgentDisabled, llm_settings, load_config
from agent.provider import Llm, Provider, provider_for
from agent.run import Question, RunRecord, investigate, store
from agent.tools import Scope
from common.db import DbSettings, Role

log = logging.getLogger("agent.service")

DRAFT_QUESTION = "What is the most likely root cause of this incident, and which fault type?"
_RUN_OF = "SELECT replay_run_id FROM incidents WHERE incident_id = %s"


def disabled_reason(env: Mapping[str, str] | None = None) -> str | None:
    """Why the agent cannot run now (shown instead of the Draft button), or None."""
    try:
        llm_settings(load_config(), env)
    except AgentDisabled as exc:
        return str(exc)
    return None


def ask(
    conn: Any,
    question: Question,
    *,
    provider: Provider | None = None,
    writer: Any = None,
    env: Mapping[str, str] | None = None,
) -> RunRecord:
    """Investigate `question` over `conn` (`readonly`) and store the run (as `agent_writer`, or
    over `writer` if given). `provider` replaces the configured one (tests). Raises
    `AgentDisabled` if the agent is off, `LookupError` for an unknown incident, and a database
    error if the run cannot be stored."""
    cfg = load_config()
    settings = llm_settings(cfg, env)
    row = conn.execute(_RUN_OF, (question.incident_id,)).fetchone()
    if row is None:
        raise LookupError(f"no incident {question.incident_id}")
    llm = Llm(provider or provider_for(settings), settings, cfg)
    scope = Scope(conn, row[0], cfg.tools)
    record = investigate(scope, llm, question, max_tool_calls=cfg.caps.tool_calls_per_question)
    if writer is None:
        with DbSettings.from_env(Role.AGENT_WRITER).connect() as own:
            store(own, record)
    else:
        store(writer, record)
    log.info(
        "%s: agent run %s by %s: %s on %s, %d LLM calls, %d tool calls, %d+%d tokens%s",
        record.incident_id,
        record.run_id,
        record.operator,
        record.status,
        record.model,
        record.llm_calls,
        record.tool_calls,
        record.tokens_in,
        record.tokens_out,
        f" ({record.failure_reason})" if record.failure_reason else "",
    )
    return record
