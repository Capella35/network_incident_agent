# 04 — Correlation and root cause

Groups the alarm storm into **one incident** and ranks the most likely **root node**. Built in Milestone 3 (`milestones/milestone-3.md`). Drawn from `PROJECT.md` → What is being built (item 6) and `01-domain-model.md`. The details left open here were settled in Milestone 3 (2026-11-29) and are described below.

## Behavior
- The correlator (`src/correlation/`) groups alarms **in time** and **across the topology graph** (cell → site → aggregation node → core) into one incident.
- **Incidents open only from detector output, never from ground truth** (Rule 6).
- **Grouping** (`correlation.group`, settings in `src/correlation/correlation.yaml`): alarms of one replay run and detector version, on cells under the **same aggregation node**, chain into one incident while each is at most `window` = 6 intervals (one hour) after the incident's last alarm; a longer gap opens a new incident. An incident **settles** (takes no more alarms) once data time is more than `settle` = 6 intervals past its last alarm. Incident IDs are deterministic (run, first alarm, correlator version). Tuned on the validation weeks (Milestone 3 Step 6; `DECISIONS.md` 2026-11-29).
  - *Milestone 10 Step 4 (2026-12-23): grouping by transport segment.* An alarm's segment is the aggregation nodes its site's uplinks reach (its own, and a backup uplink's). It joins every open incident holding one of them, and the incidents it joins become one (the one opened first keeps its ID). Through a backup, one failure can make sites under two aggregation nodes alarm together. Ring neighbours alone do not join: in the confirmed plan they did, but that only merged unrelated faults and split none (the user's decision 2026-12-24). `make topology` refuses a topology where one failure would split into two incidents (`topology.split_failures`). Without transport links this is the single aggregation node, as before. `Incident.aggregation_nodes` lists those of its cells' sites, and ranking reads evidence for all their cells. Window and settle unchanged until re-tuned on validation (after the first report, reason recorded).
- **One incident per cause** (`correlation.split`, Milestone 13; `REVISION` 9; setting `split`). Two unrelated faults in one segment and window share an incident; its candidates start at their common ancestor, so a failed cell or site is not even on the list. After grouping, each incident is checked:
  1. If its #1 root matches a signature and cuts off every alarming cell, one cause explains it: it stays whole.
  2. Otherwise the best root a signature matches, among its own candidates and the #1 root of each alarming site alone, takes the alarms on the cells it cuts off. The rest is looked at again in the same way.
  3. A later part becomes its own incident only if its own #1 root matches a signature and cuts off all its cells, and it does not open in the same interval as the first part (one failure takes its cells down together). Everything else, stray alarms and rerouted sites included, stays with the first part.

  4. *Milestone 14 (`REVISION` 10; setting `keep_overload`):* if the first part's root matches the signature of a failed node or link, a later part whose own #1 root matches the overload signature stays too: rerouted traffic overloads neighbor sites, an effect of the failure and not a second one.

  Every alarm ends in exactly one incident; a part's ID comes from its own first alarm. **Known limits:** faults that alarm in the same interval, or on the same cells one after the other, are not separated; and one failure whose sites first alarm in different intervals comes apart if no root matches the whole incident (single faults spread over 2+ incidents: 19.3% -> 19.8%). Step 4 looks only at the first part: if the failed node or link is a later part, the overload beside it still becomes an incident of its own. It also checks neither that the overload began after the failure nor that the failure reroutes traffic, so it can hide real congestion; on 160 development schedules that was 4 and 10 of the 93 parts it kept, none of them a real congestion fault. Judged once on 160 unseen SYNTHETIC validation schedules: such faults' root #1 27.3% -> 67.3% (`00-overview.md`, Milestone 13). Step 4 was judged once on 160 others: backhaul incidents labeled wrong 14.6% -> 12.2%, kept, over the 10% bar (`00-overview.md`, Milestone 14).
- **Root-node ranking** (`correlation.rank`): candidates are the affected cells' lowest common ancestor and every ancestor up to the core (for a single cell: the cell, its site, …). Score = `signature × match + coverage × coverage + purity × purity`, weights 1/1/1: *match* is the best of the fault signatures (`01-domain-model.md` §4) whose fault type may have the candidate's level as root, in [0, 1], over KPI values against the training-week seasonal baseline plus change events; *coverage* is the share of the candidate's cells alarming; *purity* the share of the incident's cells under it. Ties go to the deeper candidate.
  - **Milestone 10 (mesh).** Candidates also include every aggregation node, link and compound link pair (`Index.compound_pairs`) whose failure cuts off one of the incident's cells. A candidate's cells are its **footprint**, the cells its failure cuts off (`Index.lost_cells`; on the tree, the cells under it). `backhaul` and `link_cut` use the reachability predicate `sites_unreachable`: at least `sites_down_share_min` of the footprint's sites down, timed by when they lost traffic (not their first alarm, which the detector delays); rerouted sites need not alarm. **Twins** (one footprint: a site's power and its only uplink, an aggregation node and the ring links around it, the core and its uplinks) are indistinguishable in the telemetry, so they rank together by their best score: those a signature matches first, then the simplest explanation (one element before a pair, a node before a link, deeper first); different footprints tied on score keep the candidates' order (deeper first; `REVISION` 4). A compound pair is one candidate (`node_id` the first link, `also` the second). Root #1 is graded strictly (exactly what failed); "#1 or a twin" is reported beside it, informational only. The ranked list is stored (`root_candidates`), each with its best-matching signature.
  - **Milestone 11 (dying gasp, SYNTHETIC; `REVISION` 8).** A site that lost service in the incident's evidence window (a cell below the `power_loss` signature's `traffic_ratio_max`, `faults.yaml` `power_loss`) is matched to the outage nearest the incident's opening: the start of that run of lost-service intervals. If the site sent no dying gasp (`power_events`) at that interval or the one before, it is **silent**: in its tie group the links go before every node (a site whose uplinks are cut stays powered and sends nothing). A site that sent one keeps the order above. A site that only degraded (a config push) sends no gasp either way and keeps the order above. The gasp is a tie-break inside a footprint, never a score, and no signature changes. Offline and streaming read the run's power events alike (`Inputs.power`; `power_events` in Postgres).
  - **Milestone 15 (battery alarms, SYNTHETIC; `REVISION` 11).** A "running on battery" alarm at most `battery_lookback` (24 intervals = 4 hours, how long a site battery may last: a domain assumption, not tuned) before the site lost service counts as a dying gasp does for this tie-break: the site is not silent. 0 = not read, the baseline of `make many-schedules`.
- **Streaming = offline:** the streaming correlator (`correlation.service`, Kafka `alarms` → Postgres) calls the same functions and writes an incident only once final (settled at a one-day watermark, or the run finished); `make correlate-check` proves the incidents identical to the offline correlation (Milestone 3 Step 8).
- **Consistency constraints** (`01-domain-model.md` §4) are checked on every incident: every affected cell is a descendant of the root node, and the fault type's root level matches.
- **Alarm-to-incident compression ratio** is reported (Definition of done) and shown on the "alarm storm vs. incidents" dashboard.

**Known limit (Milestone 16, 2026-12-31):** an incident is written once, when it is final. That suits a fast replay. At live speed (one interval per 10 minutes) the 60-second quiet rule closes every incident at every update: 494 incidents became 5,138 on 9 SYNTHETIC schedules (`make live-speed`). No setting fixes it; see `evals/results-log.md`.

## Quality bar
Correct root node ranked **#1 in ≥ 80%** of multi-cell incidents (`00-overview.md`, measured as in `09-evals.md`).

## Incident record

The record every later stage reads and adds to (classifier: labels; agent: draft; console: human decisions). Fields marked **inferred** were inferred. Milestone 3 stores the correlator's fields in Postgres `incidents` / `incident_alarms` (`infra/db/005_incidents.sql`): `incident_id`, `opened_at`, alarm membership, `affected_cells`, `root_node_id`, `root_node_level`, `root_candidates`, `detector_model_version`, plus `replay_run_id`, `updated_at`, `settled`, `constraint_violations` and `correlator_version`. Labels, report text, evidence, the agent draft and the human fields come with their milestones.

| Field | Type | Meaning |
|---|---|---|
| `incident_id` | string | Unique incident ID |
| `opened_at` | timestamp | The first alarm's interval (data time, so offline and streaming agree; from detector output only) |
| `alarm_ids` | list[string] | Cell alarms grouped into this incident (table `incident_alarms`) |
| `affected_cells` | list[string] | Cells in the incident (blast radius) |
| `root_node_id` | string | Top-ranked root node (cell, site, aggregation node, or core) |
| `root_node_level` | enum | The root's topology entity type from `common.domain`: `Cell` / `Site` / `AggregationNode` / `Core` |
| `root_candidates` | list[{node_id, score, signature}] | Ranked root-node candidates, best first; `signature` = the best-matching fault type's signature, or none |
| `fault_category` | enum | `cell_outage` / `site_power` / `backhaul` / `congestion` / `config_push` / `no_fault` |
| `severity` | enum | `minor` / `major` / `critical` |
| `owning_team` | enum | `RAN` / `Field Ops` / `Transport` / `RAN Capacity` / `Core/Config` |
| `classifier_confidence` | float | Inferred: XGBoost probability of the predicted category |
| `reported_description` | string | Noisy human-style report |
| `evidence` | list[ref] | Telemetry windows / charts attached as evidence |
| `agent_draft` | string | Ops agent's root-cause draft with citations (optional) |
| `status` | enum | `open` / `approved` / `corrected` / `closed` / `escalated` — changed by a human only |
| `human_decision_by` | string | Who approved, corrected, closed, or escalated |
| `human_correction` | object | Corrected labels/root node; stored as labeled data |
| `detector_model_version` | string | MLflow version of the detector that raised the alarms |
| `classifier_model_version` | string | MLflow version of the classifier |
| `audit_trail` | list[event] | Every change with timestamp and actor |
