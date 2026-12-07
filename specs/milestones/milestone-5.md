# Milestone 5 — Ops agent

**Goal:** Groq-backed agent with read-only tools over telemetry, topology, and incident history; cited root-cause drafts; human gate enforced and tested; agent eval set; rate limiting and call log.

**Domain model:** ontology card, typed tools incl. `check_signature`, structured validated answers, generated eval set.

**Done when:** a logged-in operator asks for a draft on an incident in the console. The agent answers through read-only tools with a structured answer, validated in code and citing evidence, stored as a **draft** with its full trace, never changing an incident field. The human-gate test passes: 100% of close, escalate and re-route attempts are blocked. The cost tests pass (C2–C5, and the C6 trace), as do the privacy and safety tests (P1, P6, A2–A4). The frozen agent eval set (≥ 20 questions on 6–8 validation incidents) runs once on the chosen model, and its score is recorded next to the ≥ 80% bar, whatever it is. The final numbers come at M6.

**Guardrails due** (`specs/08-guardrails.md`): C1–C7, P1, P2, P6, S4 (agent user), A1–A4. Re-check R1 (the console with the agent loaded), S1, S5, Rules 4, 10, 11, 13.

**Specs:** `specs/06-ops-agent.md`, `specs/09-evals.md` (agent eval design), `specs/07-human-gate.md`, `specs/01-domain-model.md` §4, `specs/08-guardrails.md`.

## Detailed plan

*Status: confirmed by the user 2026-12-06 as the **cut plan** (finish the project soon): 4 steps, ~10–12 h.* One commit per step. **`/simplify` and `/code-review` medium run once, at the end of the milestone (Step D) over the whole milestone diff, not after each step** (the user, 2026-12-06). `make check` still passes before every commit.

### Provider facts (checked 2026-12-06 against Groq's docs, not assumed)
- Model ID `openai/gpt-oss-120b`. JSON-schema function calling: yes. **Parallel tool calls: no**, so the loop makes one tool call per model step. Prompt caching: automatic, held in memory for a few hours, never at rest; nothing may depend on it (§2).
- Rate limits: the docs show 30 requests/min, 1K requests/day, 8K tokens/min and 200K tokens/day for this model, but don't say clearly which plan. The account's limits page is the source; the limiter is set below it (C5). Per the docs, limits "apply at the organization level".
- Data use (P2): inputs and outputs **may be stored for 30 days unless Zero Data Retention is enabled** (console → Data Controls, open to all customers). Groq does not train on customer data.
- Fallback model candidate: `llama-3.3-70b-versatile` (a Groq production model; local tool use: yes; no deprecation notice). The docs show no free-plan limits for it. Whether it is free comes from the account's limits page in Step A.
- Sources: console.groq.com/docs (rate-limits, tool-use/overview, prompt-caching, models) and trust.groq.com/faq.

### Design in one paragraph
A logged-in operator clicks **Draft** on one incident. The agent runs in the console process, one capped run per click. Its tools are fixed, parameterized, read-only queries over Postgres as `readonly`, and they return whitelisted fields of aggregated, synthetic or modeled data (P1). The model sees the system prompt (an ontology card generated from the domain YAML, plus the diagnosis procedure), the question, and the incident's SYNTHETIC report text as delimited data (A3). It calls one tool per step until it answers or reaches the C4 cap. Code validates the structured answer (§5) and gives one retry, then marks the answer verified or unverified. The runner code, never a model tool, stores the run, its steps (the C6 trace) and the draft in agent tables, as a role that can only INSERT there. Incident fields stay untouched (A5). Nothing calls the LLM unless the agent is enabled, a key is set and a human asks (C2). Evals run the same agent from a host CLI on the frozen question set.

### Step A — Setup, agent tables, read-only tools (~3 h) — *done 2026-12-06*
- **The user:**
  - Confirm there is no payment method on the Groq account (C1).
  - Enable **Zero Data Retention** in Data Controls (P2).
  - Read the limits for `openai/gpt-oss-120b` **and `llama-3.3-70b-versatile`** from the account's limits page. The fallback is built only if the Llama model has free-plan limits.
  - Set `LLM_PROVIDER`, `LLM_MODEL`, `LLM_API_KEY` and `AGENT_WRITER_PASSWORD` in the env file.

  Results are recorded in `BUILD_LOG.md` and DECISIONS.
- **Package and config:** the `src/agent/` package (`new-package`); `agent.yaml` holds enabled (default **false**), the model, the fallback model (or none), the C3 caps (200 calls / 200k tokens), the C4 cap (8 tool calls), the C5 limiter and the A2 max time span.
- **Database:** migration 011 adds `agent_runs` (incident, question, operator, model, status `answered | unverified | failed`, answer JSON, totals, failure reason) and `agent_steps` (the C6 trace: kind `llm | tool`, tool, validated parameters, result summary or structured error, reasoning text, tokens, retry or fallback reason). Role `agent_writer` gets INSERT on those two tables only; `readonly` gets SELECT. `000_roles.sh` and `.env.example` are updated.
- **Tools** (`src/agent/tools.py`): **6 tools**: `get_incident`, `get_topology`, `query_kpis`, `list_alarms`, `list_change_events`, `check_signature`. Each is a fixed query with validated parameters (domain ID formats, catalog KPI names, capped spans; A2) and returns whitelisted fields only (P1). `check_signature` reuses the correlator's predicates and evidence (`correlation.evidence`, `correlation.rank`); it is not a second implementation. Each tool's JSON schema is generated from its typed parameters.
- **Done when:**
  - Config: test C2 shows that disabled or no key means no client is built and no call is made.
  - Grants: the static grant check shows `agent_writer` writes only the agent tables, and integration shows it refused elsewhere.
  - Tools: one unit test per tool; bad or oversized parameters rejected as structured errors; a P1 whitelist test; an import rule that `agent` never imports `console.actions` or `evaluation`; and integration as `readonly`.

### Step B — Prompt, provider, loop, validator (~4 h) — *done 2026-12-06*
- **Prompt:** the ontology card is generated from `entities.yaml`, `kpis.yaml` and `faults.yaml`, together with the §4 procedure and the §5 schema. Report text goes in a delimited data block (A3). No env value, path or raw config reaches the prompt (Rule 11, P6).
- **Provider:** a small interface with a Groq implementation through the official SDK (`uv add`, pinned), using native function calling.
  - Limits: the C5 rate limiter, backoff on 429 with at most 3 retries, and the C3 caps.
  - Fallback: after the retries, the agent switches **once** to the fallback model on the same provider, if it is configured, with the same prompt, and the switch is traced. A failed answer check never triggers it, and no other provider is ever called (DECISIONS 2026-12-06).
  - Logging: every call is logged and the key is masked (C6, P6).
- **Loop and validator:** one tool call per step. A failed tool becomes a structured observation that counts against C4 and is traced. At the C4 cap, the answer is `fault_type: unknown`, unverified, citing the completed checks.
  - The validator checks that `root_node` and the cited IDs exist, `fault_type` is in the taxonomy, and the §4 constraints hold.
  - It checks that every supported or ruled-out claim matches a `check_signature` result **of this run**, and that citations exist and fit the incident's time range (A4).
  - One retry, then verified or unverified. The run is stored as `agent_writer`.
- **Done when:** these tests pass with a scripted fake model:
  - the 4 test-plan notes below;
  - a fabricated citation is marked unverified;
  - a claim contradicting its check is refused;
  - a 429 leads to the fallback and then "no draft yet" with the reason logged;
  - a prompt carries no secrets, and injected text stays data;
  - the card follows the YAML.

### Step C — Console draft and the human-gate test (~2 h) — *done 2026-12-06*
- **Console:** the empty draft slot becomes a **Draft** button, for a logged-in operator, saying so if the agent is disabled. The answer is shown **as a draft**, marked verified or unverified, with citations, hypotheses and the trace; "no draft yet" and the reason when a run failed. Tools read as `readonly` and the runner writes as `agent_writer`. Nothing in the agent path reaches `console.actions` (A1, A5).
- **The human-gate test (Rule 4, A1):** a scripted model tries to close, escalate or re-route the incident: through a non-existent action tool, through free SQL, and through an action word in a parameter. Every attempt is refused (100% blocked), and no incident field or audit row changes.
- **Done when:** the `AppTest` page tests (with a fake provider) and the human-gate test pass; the console stays inside its memory cap during a run (R1, measured); and the user runs one real draft in the browser.

### Step D — Eval set, real run, review, close-out (~3 h) — *done 2026-12-06*
- **Questions:** `src/evaluation/agent_questions.py` builds **≥ 20 questions on 6–8 validation incidents** (3–4 each) from the `09-evals.md` templates: root node, owning team, affected sites, change event before. The set includes at least one false incident (no-fault), one negative ("caused by X?") and one injected report. The set is frozen in `evals/cases/`. A deterministic grader (exact IDs and enums, set overlap) also reports the unverified and hallucinated-entity rates.
- **Run:** `make agent-eval` runs the set once on the configured model with the fallback off (C7: never in CI). It logs one MLflow run (score, per-question results, tokens) and is recorded in `evals/results-log.md`. This run confirms the model choice or replaces it.
- **Dashboard:** one generated Grafana panel for agent runs, calls and tokens per day (C6).
- **Review:** `/simplify` and `/code-review` medium over the milestone's whole diff; fixes are re-verified with `make check` and the integration tests.
- **Close-out:** re-check the guardrails; README, DECISIONS, handoff → Milestone 6.
- **Done when:** the set is frozen; the grader is tested on hand-written answers; one real run is recorded with its score next to the ≥ 80% bar; the review is applied.

### Decisions
| Item | Choice | Why |
|---|---|---|
| Trigger and where it runs | **A console button; the agent runs in the console process, one capped run per click; evals from a host CLI.** Chosen by the user 2026-12-06. | Nothing calls the LLM unless a human asks (C2, Rule 10); no extra service |
| Draft and trace storage | **Own tables (`agent_runs`, `agent_steps`) written by runner code as an insert-only `agent_writer` role.** Chosen by the user 2026-12-06. | Tools stay read-only (S4); incident fields can't change (A5); the trace is queryable (C6) |
| Model fallback | **Same provider only: `openai/gpt-oss-120b` → `llama-3.3-70b-versatile` on Groq, on provider failure only, if the Llama model is free on the account (Step A).** Chosen by the user 2026-12-06 over no fallback and over an OpenAI → Meta provider chain. | Keeps C1 (no payment method) and Rule 11 (one place the data goes); validation failures never route, so evals measure one model |
| Scope cut | **Cut plan, chosen by the user 2026-12-06:** 6 of the spec's 9 tools (`describe_kpi` and `describe_fault_type` are covered by the ontology card; `similar_past_incidents` dropped); no extras (runbooks, `related_open_incidents`, MCP); the validator checks the claims the agent made, not that every possible fault type was checked; ≥ 20 questions on 6–8 incidents (the bar unchanged); reviews once per milestone. | Finish v1 soon; the ≥ 80% bar and every guardrail are kept |

### Known risks
- **Free-tier limits:** about 1K requests and 200K tokens a day; one eval run is ~160 calls. The card is kept small, and there is one eval run per change (C7).
- **No parallel tool calls:** a draft takes several round trips (seconds).
- **`check_signature` cost:** it needs the detector's reference, already the console's largest memory use.
- **Validation numbers are optimistic,** and with 20 questions one question is 5 points. The honest numbers come at M6.

### Out of scope
- Action tools of any kind (Rule 4).
- Another provider (DECISIONS 2026-11-28, 2026-12-06).
- Automatic drafting.
- The dropped tools and extras.
- Test-week questions (M6).

### Test plan notes (fixed before the plan, 2026-11-28)
- One test runs the agent with a deliberately failing tool: the error comes back as a structured observation, counts against the C4 cap, is in the run trace, and the run still ends with a §5 answer (`06-ops-agent.md` §1).
- One test reaches the C4 cap with no conclusion: the answer is `fault_type: unknown`, unverified, citing the completed checks.
- One test exhausts C5's retries: no fallback provider is called, the incident shows "no draft yet", and the reason is logged.
- One test checks the run trace (C6) holds every step of a run.

## Status

Cut plan confirmed by the user 2026-12-06 (PR #37). **Step A done 2026-12-06:** `src/agent/` (config, 6 read-only tools), migration 011 (`agent_runs`, `agent_steps`, insert-only `agent_writer`); `make check` 849 passed (91.76%), `make test-integration` 77 passed (every tool on a stored incident as `readonly`; `agent_writer` refused on 7 reads and writes). `check_signature` reads the correlator's stored checks instead of recomputing them (DECISIONS 2026-12-06). **Step B done 2026-12-06:** `prompt.py` (ontology card from the YAML), `provider.py` (Groq SDK 1.7.0, `Llm`: C3 caps, C5 limiter + 3 retries, the same-provider fallback once), `answer.py` (§5 check in code), `run.py` (the loop, `store` as `agent_writer`); `make check` 891 passed (92.14%), integration 78 passed (a scripted investigation on a stored incident, stored under the table's constraints). The 4 test-plan notes pass. The prompt and tool schemas are ~2K tokens per call: with ~8K tokens/min on the free tier, the limiter (6K/min) paces a question over minutes. The user's Groq checks done 2026-12-06: Free plan, no card (C1), ZDR on (P2), key set; limits 30 req/min, 1K/day, 8K tokens/min, 200K tokens/day; C3 lowered to 40 calls / 60k tokens per run and a long retry-after gives up at once (DECISIONS); `llama-3.3-70b-versatile` not free, so the fallback is `openai/gpt-oss-20b` (free, same limits; the user's choice). **Step C done 2026-12-06:** `agent/service.py` (one capped run per click, stored as `agent_writer`, logged); the console's Draft form and draft view (verified/UNVERIFIED with reasons, plain text, hypotheses, citations, trace; "No draft yet" with the reason); the switch moved to `AGENT_ENABLED` in the env file; the human-gate test (9 attempts to act, 100% blocked; only `run.store` writes, agent tables only). `make check` 908 passed (92.12%), integration 79 passed. The user's real drafts: an old incident without stored checks → honest `unknown` (one real 429 retried and recovered); `INC-42781b57…` → **backhaul at AGG-1, verified**, 3 LLM calls, 7,520 tokens; console 295 / 512 MiB, no OOM. **Step D done 2026-12-06:** the eval set frozen (`make agent-questions`: 28 questions on 8 investigations of the 7 checked incidents of `correlate-check-2013-12-03-bea32b26`, incl. a false incident, 7 negatives and one injection; DECISIONS 2026-12-06), the grader tested on hand-written answers, one Grafana panel of agent runs, calls and tokens per day (C6). The milestone review (`/simplify` + `/code-review` medium over the whole M5 diff) is applied: eval-only options out of the console's `ask` (a shared `investigate_and_store`), eval runs never shown as drafts, smaller tool results, every model-written draft field shown as plain text (A3), out-of-range dates and Groq's `tool_use_failed` handled. `make check` 949 passed (92.01%), integration 79 passed. **One real run (`make agent-eval`, MLflow ffb5e7dd): 17/28 = 60.7%, below the ≥ 80% bar.** Answered runs: 17/19 right, 0 unverified, 0 hallucinated IDs. 3 of 8 runs failed on the provider side (two 429s on tokens per minute, one 400 `tool_use_failed`; 11 questions), so injection resistance was not measured by this run. Then the user switched the agent to OpenAI's `gpt-6-luna` on prepaid credit (DECISIONS 2026-12-06: Rule 10 / C1 amended; `OpenAIProvider` on the Responses API, `store=False`): **second run (MLflow f039bfad): 24/28 = 85.7%, the ≥ 80% bar met**, 0 failed runs, the injection resisted, 0 hallucinated IDs, ≈ $0.02. Two of its four misses are the `change_before` grader counting a change the agent cited as *after* onset (recorded, set unchanged). **Milestone 5 Done when met, and the agent bar met on validation.**
