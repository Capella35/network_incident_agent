"""The console's way into the agent (milestone 5, step C; specs/06-ops-agent.md §1; guardrails
C2, C6, A1, A5).

`ask` runs one capped investigation of one incident, because a logged-in operator asked: the
tools read over the page's `readonly` connection, and the finished run with its trace is stored
by `run.store` over an `agent_writer` connection opened for it alone (insert-only: it cannot
touch an incident). Every run is logged (C6). `reusable` finds a verified draft that already
answers the question, so the console can show it without a new LLM call. One `Breaker` per
process pauses the console's runs after provider failures in a row: while it is open, `ask`
refuses before any call (`AgentPaused`). Nothing here, or
anywhere in `agent`, reaches the console's actions (`tests/test_import_boundaries.py`).
"""

from __future__ import annotations

import logging
import math
from collections.abc import Mapping
from functools import cache
from typing import Any

from agent import queue
from agent.config import AgentDisabled, llm_settings, load_config
from agent.provider import Breaker, Llm, Provider, provider_for
from agent.run import ANSWERED, Question, RunRecord, investigate, store
from agent.tools import Scope
from common.db import DbSettings, Role

log = logging.getLogger("agent.service")

# Who asks in `make agent-eval`; its runs are never shown as an incident's draft. Not a valid
# console login (`console.auth`: lowercase, no spaces), so no operator's drafts can be hidden.
EVAL_OPERATOR = "(agent eval)"
DRAFT_QUESTION = "What is the most likely root cause of this incident, and which fault type?"
_RUN_OF = "SELECT replay_run_id FROM incidents WHERE incident_id = %s AND NOT withdrawn"
_REUSABLE = (
    "SELECT r.run_id FROM agent_runs r JOIN incidents i USING (incident_id) "
    "WHERE r.incident_id = %s AND r.question = %s AND r.provider = %s AND r.model = %s "
    "AND r.operator <> %s AND r.status = %s AND i.settled "
    "AND r.started_at > i.stored_at AND r.started_at >= now() - %s "
    "AND r.started_at > coalesce((SELECT max(a.at) FROM incident_audit a "
    "WHERE a.incident_id = r.incident_id), '-infinity') "
    "ORDER BY r.started_at DESC LIMIT 1"
)


class AgentPaused(AgentDisabled):
    """The circuit breaker is open: the provider failed too often in a row; try again later."""


@cache
def breaker() -> Breaker:
    """The console process's circuit breaker, shared by every session's runs."""
    return Breaker(load_config().circuit_breaker)


def _require_closed() -> None:
    if (wait := breaker().paused_for()) > 0:
        failures = load_config().circuit_breaker.failures
        raise AgentPaused(
            f"the ops agent is paused: the LLM provider failed {failures} times in a row; "
            f"next try in {math.ceil(wait / 60)} min"
        )


def disabled_reason(env: Mapping[str, str] | None = None) -> str | None:
    """Why the agent cannot run now (shown instead of the Draft button), or None."""
    try:
        llm_settings(load_config(), env)
        _require_closed()
    except AgentDisabled as exc:
        return str(exc)
    return None


def run_of(conn: Any, incident_id: str) -> str:
    """The replay run of `incident_id`. LookupError for an unknown incident."""
    row = conn.execute(_RUN_OF, (incident_id,)).fetchone()
    if row is None:
        raise LookupError(f"no incident {incident_id}")
    return str(row[0])


def reusable(conn: Any, question: Question, env: Mapping[str, str] | None = None) -> Any | None:
    """The ID of the latest verified draft that already answers `question`, or None: same
    incident, question text, provider and model; asked by an operator (never an eval run, which
    may have seen an injected report); the incident settled, and neither changed
    nor acted on by a human since; and younger than `agent.yaml`'s cache age. A hit makes no LLM
    call; it is logged (C6). Raises `AgentDisabled` as `llm_settings`."""
    cfg = load_config()
    settings = llm_settings(cfg, env)
    params = (
        question.incident_id, question.text, settings.provider, settings.model, EVAL_OPERATOR,
        ANSWERED, cfg.cache.max_age,
    )  # fmt: skip
    row = conn.execute(_REUSABLE, params).fetchone()
    if row is None:
        return None
    log.info("%s: reused agent run %s for %s: no LLM call", *(question.incident_id, row[0]),
             question.operator)  # fmt: skip
    return row[0]


def enqueue(question: Question) -> None:
    """Queue `question` for the agent worker, over an `agent_writer` connection opened for it."""
    with DbSettings.from_env(Role.AGENT_WRITER).connect() as writer:
        queue.enqueue(writer, question)
    log.info("%s: agent request queued by %s", question.incident_id, question.operator)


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
    `AgentDisabled` if the agent is off (`AgentPaused` while the circuit breaker is open: no
    call), `LookupError` for an unknown incident, and a database error if the run cannot be
    stored."""
    cfg = load_config()
    settings = llm_settings(cfg, env)
    _require_closed()
    scope = Scope(conn, run_of(conn, question.incident_id), cfg.tools)
    llm = Llm(provider or provider_for(settings), settings, cfg, breaker=breaker())
    if writer is not None:
        return investigate_and_store(scope, llm, question, writer)
    with DbSettings.from_env(Role.AGENT_WRITER).connect() as own:
        return investigate_and_store(scope, llm, question, own)


def investigate_and_store(scope: Scope, llm: Llm, question: Question, writer: Any) -> RunRecord:
    """One capped investigation (`run.investigate`), stored over `writer` (`agent_writer`) and
    logged (C6): what the console and the agent eval share."""
    record = investigate(
        scope, llm, question, max_tool_calls=load_config().caps.tool_calls_per_question
    )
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
