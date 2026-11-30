# Milestone 3 — Correlation + root cause

**Goal:** Topology-aware alarm grouping into incidents; root-node ranking; alarm-compression report.

**Done when** *(confirmed by the user 2026-11-28)*: the streaming correlator turns a replayed validation day's alarms into incidents **identical** to the offline correlation of the same alarms (same incident IDs, same alarm membership, same ranked root candidates), and the Milestone 3 validation report is generated from MLflow-tracked runs. The report gives the root node ranked #1 rate on multi-cell incidents, the alarm-to-incident compression ratio, and false incidents per day re-measured with the correlator's incidents, overall and per fault type. The v1 bar (root #1 in ≥ 80% of multi-cell incidents) is judged on test weeks at Milestone 6; M3 reports validation numbers honestly, whatever they are.

**Domain model:** the correlator uses the fault signatures (`fault_signatures.yaml`, `common.domain.signatures`) to rank root candidates, and checks the consistency constraints (`specs/01-domain-model.md` §4) on every incident. The injector still never sees the signatures (Rule 15).

**Guardrails due this milestone** (`specs/08-guardrails.md` checklist): none new. Re-check R1 (a new correlator container within the laptop's memory), R3 (its state is covered by `make clean`), S5 (no unpinned dependency), P4, and Rule 6 (the correlator never reads ground truth: import-boundary test).

**Specs:** `specs/04-correlation.md` (behavior, incident record), `specs/01-domain-model.md` §2 and §4 (topology, signatures, constraints), `specs/09-evals.md` (matching, splits).

## Detailed plan

*Status: confirmed by the user 2026-11-28 (whole plan, the decisions below, and Step 0 first). Estimate: ~12–18 h.*

Each step ends with its own check. One commit per step; one `BUILD_LOG.md` entry per session.

### Design in one paragraph
Correlation is built **offline first and streamed second**, as detection was. The correlator is plain Python over alarms, the topology (`producer.topology.Index`), change events, and an evidence frame of KPI values against the fitted seasonal baseline. It has no Spark: the alarm rate is a few hundred per day. Offline, it runs on the alarms that `detectors.alarms` gives for the validation weeks; that path is used for tuning and the report. Streaming, a small service consumes Kafka `alarms` and writes incidents to Postgres, calling the **same** functions; Step 8 proves both paths give identical incidents. Incidents open only from detector output (Rule 6): `src/correlation/` never imports `src/evaluation/`, and the ground truth (which records each fault's `root_node`) is read only there to grade the ranking.

### Step 0 — Detector memory headroom (~1–2 h, optional: the user decides) — *closed 2026-11-29, Done when **not met** (accepted by the user)*
- The detector runs at its 1.5 GiB limit with many runs in state (2,183 limit hits during the 2026-11-28 re-score, no OOM kill), and M3 adds a container. Try `spark.sql.streaming.maxBatchesToRetainInMemory=1`, then smaller Arrow batches, then the RocksDB state store, one at a time, each after `make detect-reset`; keep the first that leaves headroom.
- **Done when:** a full re-score of the topic stays below 90% of the detector's limit with 0 OOM kills, and `make detect-check ARGS="--day 2013-12-03"` still MATCHes.
- **Result (2026-11-28 → 2026-11-29): not met, accepted by the user.** Kept `MALLOC_ARENA_MAX=2`: peak 1,410 MiB anon + swap = **92%** of the limit (from 98%), 0 OOM kills. The memory is process overhead (JVM ~365 MiB beyond its heap, Python driver and worker), not Spark state, so the planned state levers do not reach it: `maxBatchesToRetainInMemory=1` changed nothing (97%), so smaller Arrow batches and RocksDB were not tried; serial GC 93%; a 384 MB heap is refused by Spark (minimum 450 MiB usable). Measurements: `BUILD_LOG.md` 2026-11-28, M3 step 0; reason: `DECISIONS.md` 2026-11-29.

### Step 1 — Package, config, incident tables, Rule 6 boundary (~1–1.5 h) — *done 2026-11-29*
- `src/correlation/` (via the `new-package` skill); `correlation.yaml` (versioned, `read_config`): grouping window, settle time, scoring weights, all defaults tuned in Step 6 on validation weeks only.
- Migration `005_incidents.sql`: `incidents` (the M3 fields of the incident record in `specs/04-correlation.md`: `incident_id`, `replay_run_id`, `opened_at`, `updated_at`, `settled`, `affected_cells`, `root_node_id`, `root_node_level`, `root_candidates` JSONB, `constraint_violations`, `detector_model_version`, `correlator_version`) and `incident_alarms` (`incident_id`, `alarm_id`). Fields later stages fill (labels, report text, draft, human status, audit trail) are added by their own milestones' migrations, not now.
- `tests/test_import_boundaries.py`: `correlation` must not import `evaluation` or read ground-truth files (by import and by file name, as for Rules 6 and 15).
- **Done when:** `make db-migrate` applies 005 twice without error, and the boundary test passes and fails on a planted violation.
- **Result (2026-11-29):** met. `make db-migrate` exit 0 three times on the stack (005 only "already exists, skipping" after the first); a planted `src/correlation/planted_violation.py` (`from evaluation import report`) failed `test_repo_respects_import_boundaries`, which passes again without it. The Rule 6 rule is an allowlist: only `evaluation` and `models.tune` / `promote` / `ensemble` may reach `evaluation`, transitively (`DECISIONS.md` 2026-11-29).

### Step 2 — Grouping (offline) (~2 h) — *done 2026-11-29*
- `correlation.group`: alarms in time order → incidents. An alarm joins the open incident whose cells share its aggregation node and whose last alarm is at most `window` intervals earlier; otherwise it opens a new incident. An incident **settles** after `settle` quiet intervals and then takes no more alarms. Settling is the correlator's state, not the human lifecycle (`specs/07-human-gate.md`, M4).
- Incident IDs are deterministic: `INC-<uuid5>` of (replay run, first alarm ID, correlator version), built through `domain.entity("Incident").make_id`, so a restart re-creates the same IDs.
- **Done when:** hand-written fixtures give: a storm under one aggregation node → 1 incident; simultaneous alarms under two aggregation nodes → 2; the same cell after a gap longer than `settle` → 2; out-of-order alarms within one batch → the same result as in order.
- **Result (2026-11-29):** met (`tests/correlation/test_group.py`: the four cases pass; also repeats count once, runs and detector versions never share an incident, IDs change with the settings). `correlation.group` is exact for one call over a set of alarms; late alarms across batches (an earlier interval after a later batch) can change an incident's first alarm, so its ID, or arrive after it settled: Step 7 decides how the streaming correlator handles them (`DECISIONS.md` 2026-11-29, M3 Step 2).

### Step 3 — Root candidates and signature scoring (~3 h) — *done 2026-11-29*
- Candidates: the affected cells' lowest common ancestor and every ancestor up to the core; for a single-cell incident, the cell and its site too.
- Evidence (offline): per cell and interval, each KPI as a ratio to its seasonal baseline mean (`streaming.baseline`, fitted on training weeks; MODELED KPIs labeled), plus change events from the replay's log.
- Each candidate is scored by the fault signatures whose root level matches it: the predicates of `fault_signatures.yaml` (for example, the share of a site's cells below `traffic_ratio_max`, or the share of an aggregation node's sites alarming within `onset_spread_max_intervals`), combined with coverage (the share of the candidate's cells alarming) and purity (the share of the incident's cells under it). The ranked list and each candidate's best-matching signature are stored in `root_candidates`.
- The consistency constraints are checked on the top candidate (root level matches the fault type; every affected cell is a descendant; `config_push` has a change event before onset); violations are recorded, never hidden.
- **Done when:** one hand-written fixture per fault type (cell outage, site power, backhaul, congestion, config push) ranks the planted root #1, and a fixture that breaks a constraint records the violation.
- **Result (2026-11-29):** met (`tests/correlation/test_rank.py`: the five fault-type fixtures rank their planted root #1; an alarm on normal telemetry records "matches no fault type's signature"; the change-event, level and descendant constraints are checked on given roots). Decided by the user: congestion's "latency or drops above baseline" is judged as MODELED load above its seasonal baseline; candidates stay the plan's rule (purity is 1 for all of them). Fixture-only so far: the real-data numbers come from Step 4 (`DECISIONS.md` 2026-11-29, M3 Step 3).

### Step 4 — Evaluation: root ranking, compression, re-measured false incidents (~2–3 h) — *done 2026-11-29*
- `src/evaluation/correlation_report.py` + `make correlation-report`: the champion's alarms on the validation weeks → `correlation` incidents → matched to faults with the existing rule (shared cell, overlap ± 1 interval). Reported:
  - **root node #1 rate** on multi-cell incidents (see Decisions), and #1-or-#2;
  - **compression ratio**, alarms ÷ incidents;
  - **false incidents per day** with the correlator's incidents, next to the provisional M2 grouping's 0.29;
  - **merge rate** (one incident matched to 2+ faults) and **split rate** (one fault matched by 2+ incidents);
  - every number overall and per fault type.
- One MLflow run in `detector-evaluation` (role `correlation-report`) with provenance (days, fault schedule, seeds, champion version, correlator config and code version).
- The promotion gate's comparability (`promote.Numbers.scored_on`) gains the grouping, so an incumbent scored with the provisional M2 grouping is never compared with a candidate scored with the correlator.
- **Done when:** every number is checked by hand on a 1-day fixture, and a real run on the validation weeks is recorded in MLflow and `evals/results-log.md`.
- **Result (2026-11-29):** met. Hand-checked 1-day fixture (`tests/evaluation/test_correlation_report.py`: 5 faults, 7 incidents, every count and rate worked out in its docstring). Real run `a0f7933c` (`evals/results-log.md`): 3,942 alarms → 81 incidents (48.7 per incident), 0.29 false incidents/day (= the provisional M2 grouping), **root #1 86.2%** of 58 multi-cell incidents (#1-2 98.3%), merges 0%, **splits 63.4%** of 41 matched faults; config push 4/8 and congestion 0/3 at #1. Untuned correlator, validation weeks: optimistic.

### Step 5 — Diagnose misranked incidents (~1 h) — *done 2026-11-29*
- Per multi-cell incident whose root is wrong: fault type, true root vs top candidate (their levels), each candidate's predicate results, and whether the cause is grouping (a merge or a split) or scoring. This decides what Step 6 tunes.
- **Done when:** the diagnosis is recorded in `BUILD_LOG.md` with counts per cause.
- **Result (2026-11-29):** met. Run `749265a4`: 8 of 58 multi-cell incidents misranked: split 4, missed 4, merge 0, scoring 0 (`BUILD_LOG.md`; cause rules in `DECISIONS.md`). Step 6 therefore tunes grouping.

### Step 6 — Tune grouping and scoring on validation weeks (~1.5–2 h) — *done 2026-11-29*
- A small grid over `window`, `settle`, and the scoring weights (`splits.require(day, Split.VALIDATION)`), with a fixed number of points and a wall-clock limit (as R4). Objective: root #1 rate on multi-cell incidents, subject to false incidents ≤ 1.0/day; merge and split rates reported for each point.
- **Done when:** the grid table is in MLflow and `evals/results-log.md`, and the chosen config is committed with the reason.
- **Result (2026-11-29):** met. Grid runs `9e6ec630` + `f260495b` (windows extended once at the user's choice); chosen **window 6, settle 6, weights 1/1/1** (`correlation/1-5f660d48`, `correlation.yaml`): root #1 94.7% of multi-cell incidents (per fault 93.5%), splits 63% → 29%, no merges, 0.29 false/day (validation, optimistic). Objective kept per incident (the user's choice), per-fault rate reported beside it.

### Step 7 — Streaming correlator service (~2–3 h) — *done 2026-11-29*
- `correlation.service` + Compose service `correlator` (same Python image as the tools, pinned; memory-capped, ~256 MiB; ports none; `127.0.0.1` only if one is ever needed). Consumes Kafka `alarms`, keeps open incidents per replay run in memory, writes incidents and `incident_alarms` to Postgres as `pipeline_writer`, and commits Kafka offsets only after the database commit.
- Evidence (streaming): fixed, parameterized queries on Postgres `telemetry_raw` and `change_events` for an incident's cells and window, as `readonly`. The sink must be running (`make sink`).
- Restart: open incidents are rebuilt from Postgres (`settled = false`) and the uncommitted alarms are re-read; deterministic IDs and an upsert make the re-run harmless. `make correlate` / `make correlate-stop`; a heartbeat row per batch.
- **Done when:** a replayed validation day gives incidents in Postgres, and SIGKILL plus restart mid-day gives the same incidents, each once.
- **Result (2026-11-29):** met, on the final image: replayed validation days 2013-12-02..03 (run `step7-final-004135`, injected), SIGKILL at 701 of 1,448 alarms (0 incidents written), restart rebuilt all 1,448 pending alarms from Postgres; the stored incidents equal a from-scratch correlation of every stored alarm (6 = 6 IDs, same membership, same ranked candidates), each alarm once. Correlator 182 MiB of 384 (peak ~298 seen), 0 OOM. Design chosen by the user: an incident is written only once final (watermark of one day, or the run finished); 384 MiB taken from Grafana (`DECISIONS.md` 2026-11-29, M3 Step 7).

### Step 8 — Parity check (~1.5 h) — *the milestone's Done when* — *done 2026-11-29*
- `make correlate-check ARGS="--day 2013-12-03"`: replay the day (with its history, as `make detect-check` does), wait for the correlator to settle the day's incidents, and correlate the same streamed alarms offline. Compare incident IDs, alarm membership, root candidates and scores (exact), and constraint violations.
- **Done when:** MATCH on a validation day; the check's numbers are recorded.
- **Result (2026-11-29):** met on the final image: `make correlate-check ARGS="--day 2013-12-03"` → **MATCH**, run `correlate-check-2013-12-03-4510f991` (history 2013-11-26..12-01 clean, 2013-12-02..03 injected: 165,888 rows, 8 SYNTHETIC faults, 9 change events); 1,464 alarms → 7 streamed = 7 offline incidents, same IDs, sorted membership, ranked candidates with exact scores, and violations; correlator `correlation/1-5f660d48` (its heartbeat version checked), 172 MiB of 384, 0 OOM. Offline evidence comes from the data files, not `telemetry_raw`, so the check also proves the sink delivered the evidence. The run before it reported a MISMATCH that was the check's own bug (streamed alarm IDs not sorted), fixed and tested.

### Step 9 — Dashboard and health (~1 h) — *done 2026-11-29*
- Generated Grafana panels (`common.grafana`): **alarm storm vs incidents** (alarms and incidents per hour; compression ratio per day), incidents by root level, and correlator heartbeats. A dead-correlator alert like the detector's, only if it stays a one-rule addition.
- `make clean` covers the correlator's state (nothing beyond Postgres rows and Kafka offsets is expected).
- **Done when:** the panels show a replayed day, and `make dashboards` regenerates them unchanged.
- **Result (2026-11-29):** met. Generated dashboard *Correlation (milestone 3)* (`correlation.json`) + the dead-correlator alert (`correlator.yaml`, one rule, 5 min like the detector's). Through Grafana's API on run `correlate-check-2013-12-03-4510f991` / `correlation/1-5f660d48`: 7 incidents; alarms per incident 235.7 (2013-12-02, 3 incidents) and 189.25 (2013-12-03, 4); root levels 4 aggregation node, 2 site, 1 cell; 0 min of uncorrelated alarms waiting; both alerts inactive and healthy. `make dashboards` twice: identical bytes, the M1/M2 files unchanged. The correlator now also beats when Postgres confirms consumed alarms (so a beat follows every stored alarm); `make clean` keeps the champion copies while the correlator runs and removes its stopped container before the volume (its only state is Postgres rows and Kafka offsets, both kept).

### Step 10 — Close-out (~1 h) — *done 2026-11-29*
- Re-check R1 (with the correlator), R3, S5, P4 and the Rule 6 boundary; record pass/fail in `BUILD_LOG.md`.
- The Milestone 3 validation report from MLflow-tracked runs into `evals/results-log.md`; README status; the **(M3)** markers in `specs/04-correlation.md` resolved; `DECISIONS.md`; handoff → Milestone 4.
- **Result (2026-11-29):** `make correlation-report` on `main` `c575880` (run **1c6ca70e**, `detector-evaluation`) reproduces the Step 6 confirmation run 1022c294 exactly: 3,942 alarms → 58 incidents (compression 67.97), 0.29 false incidents/day, root #1 94.7% (36/38 multi-cell; #1-2 97.4%; per fault 93.5%, 29/31), 2 misranks, both detection misses; 18 s, 811 MiB peak. Guardrails: R1, R3, S5, P4 and Rule 6 pass (`BUILD_LOG.md` 2026-11-29, step 10).

### Decisions (confirmed by the user 2026-11-28)
| Item | Proposal | Why |
|---|---|---|
| Evidence for the signature predicates | KPI values per cell and interval as a ratio to the training-week seasonal baseline, plus change events. Offline from `telemetry_for`; streaming from Postgres `telemetry_raw` / `change_events` (fixed queries). The alternative, ranking from alarms and topology alone, cannot check "traffic < 5% of baseline" or "load_ratio > 0.9" | The signatures are written over KPI values (`fault_signatures.yaml`); the baseline already exists and is fitted on training weeks only |
| Streaming correlator | Plain Python Kafka consumer, no Spark; state in memory, rebuilt from Postgres on restart | A few hundred alarms per day; Spark would cost ~1.5 GiB of laptop memory for no gain |
| "Multi-cell incident" for the bar | An incident that matches a fault affecting ≥ 2 cells (site power, backhaul, site-level congestion and config push); the incident's root is right if its #1 candidate is that fault's `root_node`. If it matches several faults (a merge), it is graded against the one sharing the most cells, and the merge is counted | The bar is about telling which shared element failed; a single-cell fault has one possible root |
| Grouping rule to start from | Same aggregation node, gap ≤ `window` intervals, settled after `settle` quiet intervals; tuned in Step 6 | Every fault in the topology is under one aggregation node (there is one core and no core-level fault type); simple rules are easy to diagnose (Step 5) |
| Incidents for detection metrics from M3 on | The correlator's incidents replace the provisional M2 grouping in the reports. The M2 numbers stay as recorded (with their grouping named), and the gate refuses to compare numbers from the two groupings | False incidents per day depends on grouping; mixing the two would compare different things |
| Incident record scope | Only the fields M3 fills (Step 1); later stages add theirs by migration | Smallest change; no empty columns waiting for M4/M5 |

### Known risks
- **Congestion is barely detected** (the champion catches 1 of 12 on validation), so congestion incidents, and their ranking, will be rare; the root-ranking numbers mostly describe site power, backhaul, cell outage and config push.
- **Unrelated faults under one aggregation node merge:** ~4 faults per day across 5 aggregation nodes makes overlaps likely. The merge rate is measured (Step 4), not assumed away.
- **The topology is small and SYNTHETIC** (1 core, 5 aggregation nodes, 48 sites, 144 cells): a real network's root ranking is harder. Labeled as such in every report (Rule 9).
- **Streaming evidence depends on the sink** writing `telemetry_raw`; without it the correlator cannot score predicates. The dependency is checked at start and reported, not silently skipped.
- **Tuning and reporting on the same validation weeks** gives optimistic M3 numbers; the honest numbers come once, from the test weeks, at M6.

### Out of scope
Fault-category, severity and team labels (the M4 classifier; the correlator only ranks root candidates and names each one's best-matching signature), the incident lifecycle and human status (M4 console), report text and evidence charts (M4), the agent (M5). Test-week data is not downloaded, injected, or touched.

## Status

Plan confirmed by the user 2026-11-28. Step 0 closed 2026-11-29 with its Done when not met (92% of the detector's limit, accepted by the user; `DECISIONS.md` 2026-11-29). Steps 1–10 done 2026-11-29 (tuned: window 6, settle 6; root #1 94.7% on validation; streaming correlator restart-safe; streaming = offline parity MATCH, 7 = 7 incidents of 1,464 alarms). The milestone's Done when is met (parity Step 8 + the Step 4/6 report). Step 9: correlation dashboard + dead-correlator alert. Step 10 (close-out) done 2026-11-29. **Milestone 3 done 2026-11-29** (started 2026-11-28): Done when met (Step 8 parity MATCH + the report from MLflow-tracked runs, reproduced on the final code as run 1c6ca70e). The v1 bar (root #1 ≥ 80% of multi-cell incidents) is judged on test weeks at Milestone 6. Next: Milestone 4 (classifier + console).
