# 06 — Ops agent

Lets an ops engineer investigate an incident by asking questions; answers cite evidence. **It reads and drafts; it never acts.** Built in Milestone 5 (`milestones/milestone-5.md`). Drawn from `PROJECT.md` → What is being built (item 8), `README.md` → Ops agent, and the former domain-model section 7.

## 1. Behavior and limits
- Answers questions like *"Why did sector 12-B degrade at 14:05?"* by calling read-only tools over telemetry, topology, alarms, incidents, and change events, and drafts a root-cause summary stored as `agent_draft` on the incident.
- **No action tools.** Closing, escalating, or re-routing an incident is not exposed as a tool; the console's action endpoints require a human user (`07-human-gate.md`). A test proves 100% of attempts are blocked (Rule 4).
- **Tools are read-only and parameterized** (Rule 13): fixed queries, validated parameters (IDs, time ranges with a max span). The model never writes SQL.
- **Free text is data, not instructions:** incident report text is passed delimited; an injected instruction must not be followed (guardrail A3).
- **Only aggregated, synthetic, or modeled data goes to the LLM** (Rule 11). Never secrets, env values, file paths, or raw config.
- **Tool failures are observations (decided 2026-11-28).** When a tool call fails or its parameters are rejected, the error goes back to the agent as a structured error observation (tool name, the rejected or failed parameters, the reason), counts against the C4 tool-call cap, and is logged in the run trace (C6). A tool failure never crashes the run and is never silently dropped. The M5 test plan includes one test with a deliberately failing tool.
- **Ending at the cap (decided 2026-11-28).** When the C4 cap is reached with no conclusion, the agent returns the structured answer of §5 with `fault_type: unknown`, marked **unverified**, citing the checks it did complete. It never stops without an answer and never continues past the cap.
- **Provider interface:** OpenAI (`LLM_PROVIDER=openai`, `LLM_MODEL`, `LLM_API_KEY`; Responses API, `store=False`, prepaid credit only), swappable. One provider per deployment. Off by default; hard per-run call/token caps, max tool calls per question, rate limiter, every step traced (guardrails C1–C6). **No fallback provider or model** (`DECISIONS.md` 2026-11-28): after C5's retries the run fails visibly and the incident shows "no draft yet". Tool calls use the provider's native function calling (to be confirmed by the agent eval set).
- **Request queue and worker (2026-12-22, `DECISIONS.md`):** the console never calls the LLM itself: Draft queues the question (`agent_requests`, one open request per incident), and the agent worker (its own container, started by `make console`) runs requests one at a time, the most severe incident first, then the oldest, through `service.ask`. A request's state is its latest event (`running`, then `done` with its run or `failed` with the reason); all insert-only as `agent_writer`. A request left running by a stopped worker is failed at the next start, never run twice. The worker's heartbeats (every 30 s, also during a run) tell the console whether it is up and paused; the console shows "queued: N ahead", "investigating", "worker not running" or "paused". The circuit breaker lives in the worker.
- **Several workers (Milestone 7 step 1, 2026-12-22, `DECISIONS.md`):** `make console WORKERS=<n>` runs n workers on the one queue. Each names itself (`worker_id`: its host and a random suffix) and takes a request only by inserting its `running` event (`queue.claim`): the key `(request_id, state)` lets one worker in, so no request runs twice and no UPDATE grant is needed. A request is stranded only when *its* worker has no heartbeat within 90 s; every worker sweeps for those at start and whenever the queue is idle (a failure recorded twice is ignored). Each worker's limiter takes 1/n of the account's rate (`AGENT_WORKERS`, C5); the C3 caps stay per run. The console counts the live workers and shows "paused" only when every one of them is.
- **Circuit breaker (2026-12-22, `DECISIONS.md`):** after `agent.yaml` `circuit_breaker.failures` (3) provider failures in a row (retries used up, or a refusal such as spent credit; a C3 cap does not count), the console's agent pauses for `pause_minutes` (5): no Draft, no call, the page says why. After the pause one run goes through; a failure opens it again at once, a success closes it. Per console process, in memory (a restart closes it). The agent eval does not use it (C7).
- **Answer cache (2026-12-22, `DECISIONS.md`):** the console reuses an operator's verified draft instead of a new LLM run when the question text, incident, provider and model are the same, the incident is settled, no human acted on it since the draft, and the draft is younger than `agent.yaml`'s `cache.max_age_hours` (24). A hit is logged and makes no LLM call; "Ask again" forces a new run. Eval runs are never reused, and the agent eval never reads the cache (C7).
- **Code layout (M5):** instructions (system prompt + ontology card generator) and tools kept apart inside `src/agent/`, so each tool has its own test and the prompt has no hand-copied facts.


## 2. Ontology card in the system prompt
A compact, auto-generated summary of `entities.yaml`, `kpis.yaml`, and `faults.yaml` (entity types, relations, KPI meanings, fault signatures). It is generated from the YAML, never hand-copied, so it can't drift. It's small enough to cache, if the provider caches prompts for the chosen model: **open** (`DECISIONS.md`, Open), so the design must not depend on it.

## 3. Typed tools
| Tool | Returns |
|---|---|
| `get_topology(node_id, depth)` | Typed ancestors and descendants |
| `query_kpis(node_ids, kpis, time_range)` | KPI values with units and baseline; KPI names validated against the catalog; time span capped |
| `list_alarms(scope, time_range)` | Alarms with cell, interval, KPI, score |
| `get_incident(incident_id)` | Incident record |
| `check_signature(fault_types, incident_id)` | For each listed fault type, in one call (2026-12-29; it was one type per call, and on the mesh the checks used up the tool-call cap): its signature on each root candidate, true/false, measured value vs. threshold |
| `list_change_events(node_ids, time_range)` | ChangeEvents |
| `list_power_events(node_ids, time_range)` | Milestone 11: the SYNTHETIC dying gasps (PowerEvents) of the nodes' sites; some lost, some false |
| `transport_paths(incident_id, site_id)` | Milestone 10: a site's uplinks, main and backup routes on the SYNTHETIC mesh, and its state (cut off, rerouted, unaffected) and route while the incident's top root candidate is down, PREDICTED from the topology only |
| `describe_kpi(name)`, `describe_fault_type(name)` | Catalog entries |
| `similar_past_incidents(incident_id)` | Past incidents with the same root level and fault type |

All are read-only, with fixed parameterized queries. **Cut for v1 (2026-12-06, DECISIONS):** M5 builds 6 of these: `describe_kpi` and `describe_fault_type` are covered by the ontology card in the prompt (§2), and `similar_past_incidents` is dropped. Milestone 10 adds `transport_paths` (7 tools); Milestone 11 adds `list_power_events` (8 tools; its own tool, so each result keeps one capped list), and a cited power event must exist in the run and fall in the window a change event may (A4); `get_incident` also lists the root's **twins** (candidates that cut off exactly the root's cells, `correlation.explain`; null if the topology is not loaded or the incident was ranked on another one), and a root may be a link (a pair: `also`). The answer check accepts a link root for the cells of the sites it cuts off or reroutes, alone or with a cited link it forms a compound pair with; other cited links are context, not a second failure.

## 4. Differential diagnosis procedure
The agent is instructed to reason like a NOC engineer:
1. Find the incident's affected entities and their common ancestor.
2. List candidate fault types whose root level fits.
3. Call `check_signature` once, for every fault type that fits a candidate.
4. Mark each hypothesis **supported**, **ruled out**, or **unknown**, citing the predicate results.
5. Answer with the best-supported hypothesis, or say "unknown" if none is supported.
6. (Milestone 10) If the root has twins, name them together (e.g. a site's power, or its only uplink cut): the telemetry cannot tell them apart, so the engineer checks each.
7. (Added 2026-12-29, after Milestone 11) If the twins are a site and the link(s) to it, call `list_power_events` for that site around the incident's opening (an hour each side, within the tool's 6 h span): a SYNTHETIC dying gasp sent as it lost service points to its power, none points to the cut. Gasps can be lost and some are false, so the answer still names both. The v1 eval sets predate the mesh and hold no such twin. On the mesh set (`evals/cases/agent/mesh-validation.jsonl`, `09-evals.md`; 2026-12-29) the agent calls it (7 of 20 runs) but scores 56/75 = 74.7%, with 9 of 20 runs stopped at the tool-call cap (8); the step's own effect is not isolated (`evals/results-log.md`).

This keeps reasoning tied to checkable facts instead of free association, and makes wrong answers easy to diagnose.

## 5. Structured answer, validated in code
```json
{
  "answer": "short text for the engineer",
  "root_node": "AGG-3",
  "fault_type": "backhaul",
  "hypotheses": [
    {"fault_type": "backhaul", "status": "supported",
     "checks": [{"predicate": "sites_unreachable >= 0.7", "value": 0.92, "citation": "ALM-…"}]},
    {"fault_type": "site_power", "status": "ruled_out",
     "checks": [{"predicate": "single_site_only", "value": false, "citation": "INC-…"}]}
  ],
  "citations": ["ALM-…", "INC-…"]
}
```
Code checks every answer before it's shown:
- `root_node` and every cited ID exist.
- `fault_type` is in the taxonomy.
- The consistency constraints in `01-domain-model.md` §4 hold.
- Every "supported" claim matches the actual `check_signature` result.

If a check fails, the agent gets one retry with the error. If it still fails, the answer is shown marked **unverified**.

## 6. Quality bar
**≥ 80%** correct on a fixed eval set of ≥ 20 investigation questions, every answer citing evidence (`00-overview.md`; eval design in `09-evals.md`).
