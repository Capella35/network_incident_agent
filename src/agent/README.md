# agent/

Ops agent (milestone 5; `specs/06-ops-agent.md`): investigates one incident with read-only tools and drafts a cited answer for a human. It never closes, escalates or re-routes (Rule 4): there is no such tool, and nothing here imports `console.actions` (`tests/test_import_boundaries.py`).

- `config.py` + `agent.yaml`: caps (C3, C4), tool bounds (A2), the fallback model; `llm_settings` refuses unless the agent is enabled and `LLM_API_KEY` is set (C2).
- `tools.py`: the 6 read-only tools (`get_incident`, `get_topology`, `query_kpis`, `list_alarms`, `list_change_events`, `check_signature`), fixed queries as `readonly` with validated parameters, scoped to the incident's replay run, whitelisted fields only (P1). `call` returns an `Observation`: a result, or a structured error for an unknown tool, rejected parameters or a failed query.

Drafts and traces go to `agent_runs` / `agent_steps` (`infra/db/011_agent.sql`), inserted by the runner as `agent_writer` (insert-only).
