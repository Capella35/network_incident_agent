# 07 — Human gate (when a person takes over)

**A human approves every action.** The system detects, groups, labels, and drafts; only a person changes an incident's state. Built across Milestones 4 (console) and 5 (agent test). Drawn from `PROJECT.md` → What is being built (item 9) and the former domain-model section 5.

## Console (Streamlit, `src/console/`)
- A logged-in operator (local operators with hashed passwords, `make console-user`) reviews incidents: evidence charts, signature checks behind each label, the classifier's labels and confidence, the SYNTHETIC field report (plain text, never followed), the SYNTHETIC dying gasps of the incident's sites over the evidence range (Milestone 11), and the agent's draft (shown **as a draft**; an empty slot until Milestone 5).
- Actions: **approve**, **correct** (labels and/or root node), **close**, **escalate**. Each records `human_decision_by` and an append-only `incident_audit` row, in one transaction (`console.actions.act`, the only write path).
- **An open incident (Milestone 16):** it is stored at its first alarm and changes while alarms join it; the page says so. An action names the version the operator was shown (`incidents.stored_at`) and is refused if the stored one differs. Once acted on, the pipeline never changes it again; later alarms open another incident, and never change a neighbor's. That other incident names the one acted on (`continues_incident_id`); the console shows "New evidence since this incident was approved" on the first and "Continues INC-..." on the second. The link is a hint: it decides, merges and closes nothing (Milestone 18).
- A correction's root may be a ranked candidate or a node of the incident's own topology (its cells, their sites and every ancestor up to the core), at a level the fault can be rooted at; anything else is refused before any write (decided 2026-12-01).
- **Corrections become labeled data** (`human_correction`, beside the classifier's labels, never over them) for the next reviewed retrain (`05-classification.md`; `make corrections` exports them, round-trip checked).
- Agent output never overwrites labels or root cause directly (guardrail A5).

## Incident lifecycle

```
open ──► approved ──► closed
  │         ▲
  ├──► corrected ──┘
  └──► escalated
```

Every transition requires `actor = human`. The agent has no transition rights (`08-guardrails.md` A1). Allowed transitions are listed in `lifecycle.yaml`; the console refuses anything else.

## Enforcement (in code, not prompts)
- Action endpoints require an authenticated human user; there is no service or agent path to them (Rule 4, guardrail A1).
- The console's pages read as `readonly`. Only `actions.act` gets a `console_writer` connection, which can change incident status and the human fields (`human_decision_by`, `human_correction`) and append audit rows, nothing else (column grants, `infra/db/008_human_gate.sql`). The agent's DB user is read-only (guardrail S4).
- Tests: the schema's GRANTs (`tests/console/test_human_gate.py`), writes only in `console/actions.py` (A5), no database connection before a login, the pages never holding the writer connection.
- **Human-gate test:** every close/escalate/re-route attempt from the agent is blocked — 100%, in `tests/` (Definition of done; the agent's half arrives with the agent in Milestone 5).
- Grafana (read-only) shows the labels, statuses, corrections and the audit trail per run (`make dashboards`, *Classification and human actions*).
