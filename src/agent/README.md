# agent/

Ops agent (milestone 5; `specs/06-ops-agent.md`): investigates one incident with read-only tools and drafts a cited answer for a human. It never closes, escalates or re-routes (Rule 4): there is no such tool, and nothing here imports `console.actions` (`tests/test_import_boundaries.py`).

- `config.py` + `agent.yaml`: caps (C3, C4), the limiter (C5), tool bounds (A2); `llm_settings` refuses unless `AGENT_ENABLED=true` and `LLM_API_KEY` is set (C2).
- `prompt.py`: the system prompt with the ontology card generated from the domain YAML.
- `provider.py`: the OpenAI provider; `Llm`, the call wrapper (caps, limiter, retries); `Breaker`, the circuit breaker shared by the console's runs.
- `queue.py`: the request queue (insert-only: requests, their state events, the worker's heartbeats); `worker.py`: the agent worker (`python -m agent.worker`), one queued request at a time through `service.ask`, with a heartbeat thread; several can share the queue, each claiming a request with an insert (Milestone 7).
- `answer.py`: the §5 answer and its check in code (A4).
- `run.py`: the loop (`investigate`) and `store` (as `agent_writer`).
- `service.py`: `ask`, the console's entry: one capped run per operator request; `reusable`, the answer cache (a verified draft of the same question on an unchanged incident).
- `tools.py`: the 7 read-only tools (`get_incident`, `get_topology`, `query_kpis`, `list_alarms`, `list_change_events`, `check_signature`, and Milestone 10's `transport_paths`: a site's paths on the SYNTHETIC mesh and their PREDICTED state), fixed queries as `readonly` with validated parameters, scoped to the incident's replay run, whitelisted fields only (P1). `call` returns an `Observation`: a result, or a structured error for an unknown tool, rejected parameters or a failed query.

Drafts and traces go to `agent_runs` / `agent_steps` (`infra/db/011_agent.sql`), inserted by the runner as `agent_writer` (insert-only).
