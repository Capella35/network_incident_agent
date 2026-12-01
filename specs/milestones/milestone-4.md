# Milestone 4 — Classifier + console

**Goal:** Noisy reports; XGBoost classifier tuned and registered in MLflow; Streamlit console with evidence view and approve/correct flow; corrections stored as labeled data.

**Domain model:** classifier features from the model + constraint check; `lifecycle.yaml` in the console.

**Done when** *(confirmed by the user 2026-11-29)*: a replayed validation day's incidents are labeled in Postgres by the MLflow-registered classifier, with labels **identical** to the offline classification of the same incidents; the console shows them with their evidence and lets a logged-in human approve, correct, close or escalate them, each recorded in the audit trail (corrections stored as labeled data); the human-gate, S4 and A5 tests pass; and the Milestone 4 validation report, from MLflow-tracked runs, gives the mislabel rate overall and per category on the validation weeks with **report templates the classifier never saw**, next to a signature-only baseline. The v1 bar (mislabel rate ≤ 10%) is judged on test weeks at Milestone 6; M4 reports validation numbers honestly, whatever they are.

**Guardrails due this milestone** (`specs/08-guardrails.md` checklist): **S4** (the console's DB user can change incident status and human fields only; Grafana stays read-only), **A5** (agent output is a draft, never overwrites labels or root cause). Re-check R1 (a Streamlit container within the laptop's memory), R3, S1 (console port on `127.0.0.1`), S5, and Rule 6 (the classifier never reads ground truth at inference: import-boundary test).

**Specs:** `specs/05-classification.md` (behavior, noisy reports, bar), `specs/07-human-gate.md` (console, lifecycle, enforcement), `specs/04-correlation.md` (incident record), `specs/01-domain-model.md` §4 (severity/team rules, constraints), `specs/09-evals.md` (splits, unseen templates).

## Detailed plan

*Status: confirmed by the user 2026-11-29 (whole plan, its Done when, and the four decisions below). Estimate: ~16–20 h.*

Each step ends with its own check. One commit per step; one `BUILD_LOG.md` entry per session.

### Design in one paragraph
As in Milestones 2 and 3, **offline first, streaming second**. Labeled incidents come from the champion detector and the correlator run offline over fault-injected **training** weeks (training), validation weeks (tuning, the report) and, at M6, test weeks (once). Features are built from the incident and the domain model only (blast radius per topology level, root level, the correlator's signature matches, KPI deltas, onset shape, time since a change event, and TF-IDF of a SYNTHETIC noisy report); the label is the matched fault's type, obtained through `src/evaluation/` at training and tuning time only. At inference nothing touches ground truth. The streaming correlator labels each incident when it writes it, with the registered classifier; a parity check proves streamed labels equal offline ones. A Streamlit console reads incidents as its own DB user and changes only status and human fields, through the transitions in `lifecycle.yaml`.

### Step 1 — Lifecycle, label and human-gate tables, console DB user (~1.5 h) — *done 2026-11-29*
- `src/common/domain/lifecycle.yaml` (states and allowed transitions of `specs/07-human-gate.md`; actor always human) + loader and validation in `common.domain`.
- Migration 008: on `incidents` the label fields (`fault_category`, `severity`, `owning_team`, `classifier_confidence`, `classifier_model_version`, `label_violations`), `reported_description`, `status` (default `open`), `human_decision_by`, `human_correction` (JSONB); table `incident_audit` (incident, at, actor, action, from/to status, details). Role `console_writer`: UPDATE on `status`, `human_decision_by`, `human_correction` only (column grants), INSERT on `incident_audit`, SELECT on what the console shows.
- **Done when:** `make db-migrate` applies 008 twice; integration tests show `console_writer` cannot change labels, root node or alarms, and `readonly` cannot write (S4).
- **Result (2026-11-29):** met. `make db-migrate` twice, exit 0 both (run 1: `CREATE ROLE` console_writer + 008 applied; run 2: nothing created, 008's columns skipped). `make test-integration`: 57 passed, 0 skipped, incl. 14 human-gate tests on real incidents: console_writer changes status + human fields and appends audit rows, but cannot change labels, root, `settled`, alarms, delete incidents, rewrite or delete audit rows, or set the audit time; pipeline_writer cannot write status, a human decision or audit rows, and a new incident opens `open`; readonly writes nothing. `make up` passed the preflight with the new password. The lifecycle (`lifecycle.yaml`) reads the spec's diagram as: approve open|corrected → approved; correct open|corrected → corrected; close approved → closed; escalate open → escalated (closed and escalated final in v1). Legal transitions are enforced by the console's code (Step 6); the database enforces who writes which column and the state/action names.

### Step 2 — Noisy reports (SYNTHETIC) (~2 h) — *done 2026-11-29*
- A report generator in `src/producer/` (beside the injector; Rule 15: it never reads the fault signatures): per injected fault, sometimes no report, else a human-style ticket naming a site or area and symptoms, **vague and sometimes wrong** (a wrong-symptom share and a no-detail share set in config); plus decoy reports at fault-free sites and times. Template families are split by data split (train / validation / test disjoint), so validation and test text is unseen. Written to Postgres `field_reports` by the replay (like change events) and returned by `replay.telemetry_for` offline.
- The attachment rule (`common.reports.reports_for`): an incident gets its sites' reports from an hour before its first alarm to an hour after its last (by location and time, never by fault ID). Its `reported_description` is filled where incidents are built: offline in Step 3, streaming in Step 5.
- **Done when:** fixture tests show disjoint template families per split, the configured wrong and empty shares, decoys, and the location-and-time attachment; the Rule 15 boundary test covers the generator.
- **Result (2026-11-29):** met. `tests/producer/test_reports.py` (15): families disjoint and validated (no line naming a fault type, none repeated in a family); over 3,000 fixture faults the report, vague and wrong shares land within 3 points of 0.75 / 0.25 / 0.15; decoys 1–3 per split day, never at a site and time where a fault could be seen; IDs in time order (they cannot tell a decoy); deterministic. `tests/common/test_reports.py`: attachment by site and time with a one-hour margin both sides. Rule 15 planted test for the generator. On the real validation schedule: 57 faults → 72 reports (~45 from faults, ~27 decoys; 5.1 per day). Migration 009 applied twice; `make test-integration` 58 passed.

### Step 3 — Training data and features (~2–3 h) — *done 2026-11-30*
- `make inject ARGS="--split train"` (the training seed exists; the baseline and the detectors stay fitted on the clean training days).
- `src/classification/` (new package): `features.incident_features(incident, ranking, evidence, changes, report)` → one row per incident (no ground truth); the report text attached by `common.reports.reports_for`. Record the share of false incidents and of real ones that get a report (does report presence alone tell them apart? if so, take the decoy settings to the user). The labeled frame (incidents of a split + matched fault type, `no_fault` for false incidents) is built in `src/evaluation/` and handed to training only.
- **Done when:** hand-written fixtures give the expected feature row per fault type; the labeled frames for the training and validation weeks are built and their class counts recorded.
- **Result (2026-11-30):** met. `tests/classification/test_features.py`: one planted incident per fault type gives its full expected row (signature match 1.0 for its own type, its root level, KPI deltas and onset shape), plus report attachment, the change lookback, gap rows and the frame schema. `make labels` (SYNTHETIC faults and reports, champion `detector` v1): **training weeks 88 incidents** (site_power 30, cell_outage 27, config_push 16, backhaul 15; **no congestion, no false incident**), 59 of 88 with a report (67%); **validation weeks 58 incidents** (site_power 24, cell_outage 16, backhaul 8, config_push 5, no_fault 4, congestion 1); with a report: real 31 of 54 (57%), false 0 of 4. Peak memory 1,041–1,359 MiB of the 1,536 MiB budget. **Open for the user before Step 4:** the training weeks hold no `no_fault` and no congestion example, and on validation a report appears only on real incidents.

### Step 4 — Classifier, tuning, registration (~3 h) — *done 2026-11-30*
- XGBoost over the **5 real fault types**; `no_fault` by a rule on the correlator's signature matches (an incident none fits well), its threshold tuned on validation (**chosen by the user 2026-11-30**: the training weeks hold no false incident and no congestion, Step 3); severity and team as decided below; the constraint check (`01-domain-model.md` §4: root level, severity/team rule, `config_push` needs a change event) flags conflicting predictions in `label_violations`, never hides them.
- Optuna on the validation weeks (objective: mislabel rate; per-category rates logged), MLflow runs; a **signature-only baseline** (the correlator's top candidate's signature as the category) scored the same way. Register `classifier@champion` through a gate: beats the baseline on validation.
- **Done when:** the tuned classifier and the baseline are in MLflow with per-category mislabel rates, and the champion is registered (or the gate's refusal is recorded).
- **Result (2026-11-30):** met. `make classify` (SYNTHETIC faults and reports; champion `detector` v1; training 88 / validation 58 incidents): baseline run `26676f55` and study run `367e4ce2` (60 trials, 2.1 s, peak 1,317 MiB of 1,536) in MLflow `classifier-tuning`, with per-category rates. **Classifier 9/58 mislabeled (15.5%) vs the signature baseline's 16/58 (27.6%)** → registered `classifier` v1 as `champion`. Per true category, classifier vs baseline: cell_outage 0/16 vs 4/16, site_power 1/24 vs 6/24, backhaul 0/8 vs 0/8, congestion 1/1 vs 1/1, config_push 3/5 vs 5/5, no_fault **4/4** vs 0/4. Tuning chose `no_fault_below` = 0 (the rule off, the user's choice to allow it, DECISIONS 2026-11-30): 16 of 54 real incidents match no signature (all config_push among them), so the rule cost more than it caught; false incidents are now always mislabeled. TF-IDF of the reports made no difference on validation. A first run with the rule always on gave 16/58 = baseline and was refused (recorded in MLflow). Validation numbers, tuned on the same weeks: optimistic; the bar (≤ 10%) is judged at M6.
- **Follow-up (2026-11-30, branch `m4/config-push-window`):** the config_push signature never matched (the change was outside its 5-interval window: the detector alarms on a gradual fault 6–36 intervals after onset). With `alarm_lag_max_intervals: 36`, the correlator version covering the signatures, `minutes_since_change` counting only a change followed by a decline, and the onset shape on a fixed span: signature baseline 11/58, **classifier 6/58 (10.3%), registered `classifier` v4** (study 02e7aa55, correlator `correlation/1-6ac0818d`): cell_outage 0/16, site_power 1/24, backhaul 0/8, config_push 0/5, congestion 1/1, no_fault 4/4. The remaining 6 have no training example (no_fault, congestion) or are a correlator split (site_power at a Cell root).

### Step 5 — Streaming labels + parity (~1.5–2 h) — *done 2026-11-30*
- The correlator service labels each incident on write with the champion classifier (the image gains `xgboost`; memory re-measured); `classifier_model_version` and `reported_description` (from Postgres `field_reports`) stored.
- `make correlate-check` also compares labels and confidences exactly.
- **Done when:** MATCH on a validation day including labels.
- **Result (2026-11-30):** met. `make correlate-check ARGS="--day 2013-12-03"` on the final code (run `correlate-check-2013-12-03-9e138413`, 1,464 alarms, SYNTHETIC faults and reports): **MATCH**, 7 streamed = 7 offline incidents, labeled by `classifier/4`; IDs, membership, ranked candidates, violations, report text (4 of 7 with a report) and labels with confidences identical. No image change (`xgboost-cpu` bundles its OpenMP runtime). **Correlator memory with the classifier loaded (cap 384 MiB):** process peak RSS 349 MiB (91%; ~106 MiB of it shared libraries), anonymous peak 227 MiB, cgroup peak 330 MiB, 0 throttling events, 0 OOM kills (was 264 MiB `memory.current` after the run without labels); cap raised to 448 MiB (the user's choice, R1). No champion: incidents are written unlabeled (the user's choice).

### Step 6 — Console (~3–4 h)
- `src/console/` Streamlit app; Compose service `console` (`127.0.0.1:8501`, memory cap ~256 MiB, logs in to Postgres as `console_writer`). Login as decided below; `human_decision_by` = the logged-in user.
- Pages: incidents of a run (status, labels, confidence, violations); incident detail: evidence charts (the incident's cells and window from `telemetry_raw` against the baseline), the signature checks behind the label and each root candidate, the report text shown as data, the agent draft slot (empty until M5, shown **as a draft**).
- Actions from `lifecycle.yaml` only: approve, correct (labels and/or root node → `human_correction`), close, escalate; each writes `incident_audit`. Anything not allowed is refused in code.
- **Done when:** on a replayed validation day, a logged-in user approves one incident, corrects one, closes and escalates others in the browser, and the rows and audit events are in Postgres; an illegal transition is refused.

### Step 7 — Human gate, S4, A5 tests; corrections export (~1 h)
- Tests: every action needs an authenticated human session (no service path; A1's console half), transitions outside `lifecycle.yaml` fail, `console_writer` cannot touch labels (S4), the draft slot never writes incident fields (A5).
- `make corrections`: exports human corrections as labeled data for a **reviewed** retrain (never automatic).
- **Done when:** the tests pass and fail on planted violations; the export round-trips a correction.

### Step 8 — Milestone 4 validation report (~1 h)
- `make classification-report`: the champion classifier vs the signature baseline on the validation weeks (unseen templates): mislabel rate overall and per category, constraint-violation rate, confusion matrix; one MLflow run in `detector-evaluation`; `evals/results-log.md`.
- **Done when:** the report is generated from MLflow-tracked runs and recorded.

### Step 9 — Dashboard and close-out (~1 h)
- Generated Grafana panels for labels and human actions (`common.grafana`); re-check R1 (with the console), R3, S1, S4, S5, A5, Rule 6; the (M4) markers in `specs/05-classification.md` and `specs/07-human-gate.md` resolved; README; `DECISIONS.md`; handoff → Milestone 5.

### Decisions (the first four chosen by the user 2026-11-29; the fifth follows from the first)
| Item | Proposal | Why |
|---|---|---|
| Labels for training | A training module allowlisted like `models.tune` gets incident labels from `src/evaluation/` (matched fault type; `no_fault` for false incidents); inference never imports it (boundary test) | **Chosen by the user 2026-11-29.** Supervised learning needs labels; the only ones are the SYNTHETIC ground truth. Rule 6 is about incidents opening from detector output, which stays true |
| Severity and team | Derived from the predicted category by the domain rule (`faults.yaml`); congestion's severity from its root level (Cell → minor, Site → major) | **Chosen by the user 2026-11-29.** The domain model fixes them per fault type; three separate models could disagree with their own category, which the constraint check would then flag |
| Noisy reports | Generated per injected fault on the producer side (vague, sometimes wrong, sometimes none; decoys), attached to incidents by site and time | **Chosen by the user 2026-11-29.** Like a real ticket: written about what happened, joined by place and time, never by fault ID; keeps ground truth out of the classifier |
| Console login | Local operators with hashed passwords kept in the env file (the user sets them), a Streamlit login form; no external identity provider | **Chosen by the user 2026-11-29.** Local-only project (Rule 2); the human gate needs an authenticated name per action, not SSO |
| Training data | Inject faults into the training weeks (training seed); tune on validation, test once at M6 | Training on validation would leave nothing honest to tune on; the detectors stay fitted on clean days |

### Known risks
- **Small, unbalanced data:** ~4 faults/day gives ~110 training and ~58 validation incidents, with few `no_fault` (4 in validation) and congestion rare (the detector finds 1 of 12). Per-category rates will be noisy; reported with counts.
- **The baseline may be hard to beat:** the correlator already ranks the root with the signatures (94.7% #1), so the signature-only category may be close to the classifier's. The report says so if it is.
- **Report leakage:** a template that names the fault would make the text trivially predictive; templates are vague and sometimes wrong, and the test ones are unseen.
- **Memory:** a Streamlit container (~256 MiB cap) on top of 4.7 GiB of caps, which fill Docker's memory budget; the detector runs at 92% of its cap in a full re-score.
- **Validation numbers are optimistic** (tuned on the same weeks); the honest ones come once at M6.

### Out of scope
The ops agent and its tools (M5; the console only reserves the draft slot), automatic retraining (corrections are exported for a reviewed retrain), SSO or multi-tenant users, test-week data (not downloaded, injected, or touched).

## Status

Plan confirmed by the user 2026-11-29. Steps 1–2 done 2026-11-29, Steps 3–5 done 2026-11-30 (`classifier@champion` v4 after the config_push signature fix: 6/58 validation mislabels vs the signature baseline's 11/58; the streaming correlator labels with it, parity MATCH). Next: Step 6 (console).
