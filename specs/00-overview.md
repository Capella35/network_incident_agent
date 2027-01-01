# 00 — Overview (read first)

What the product does, how the parts fit, and what "done" means for v1. Each later file specifies one part. If a spec and an older note elsewhere disagree, the spec wins; changing a bar or a behavior needs a dated reason in `DECISIONS.md` (Rule 5).

Status: design, being built milestone by milestone (`milestones/`). **Synthetic or modeled parts are labeled as such everywhere** (Rule 9): topology, derived KPIs, faults, and reports.

## Reading order

| File | What it specifies |
|---|---|
| `00-overview.md` | This file: pipeline, components, Definition of done |
| `01-domain-model.md` | Shared vocabulary: entities, relations, KPI catalog, fault types and signatures |
| `02-telemetry.md` | Data in: Milan source and processing, synthetic topology, modeled KPIs, replay, the `telemetry.raw` message |
| `03-detection.md` | Windowed features, detector candidates, the optimization objective, promotion, alarms |
| `04-correlation.md` | Alarms → one incident with a ranked root node; the incident record |
| `05-classification.md` | Fault category, severity, owning team; noisy reports |
| `06-ops-agent.md` | The investigation agent: tools, reasoning procedure, cited and validated answers |
| `07-human-gate.md` | When a person takes over: lifecycle, console actions, corrections |
| `08-guardrails.md` | What it never does: cost, privacy, security, agent safety, reputation |
| `09-evals.md` | How we check it: splits, matching, agent eval design, results |
| `milestones/` | The build plan: one file per milestone, each step with its own **Done when** |
| `HANDOFF.md` | Current build state and the next step. Read first in every session, updated last |

## Pipeline

```
Milan traffic ─► replay producer ─► Kafka: telemetry.raw ──────────────┐
                 + fault injector ─► ground-truth log (eval only)       │
                                                                       ▼
                                                 Spark Structured Streaming
                                                 windowed features + promoted detector
                                                                       │
                                                         Kafka: alarms ▼
               topology graph ───────────────────────────► correlator ─► incident + root node
                                                                       │
                                                        XGBoost classifier ─► category / severity / team
                                                                       │
                                                                  PostgreSQL
                                                     ┌─────────────────┼──────────────────┐
                                                     ▼                 ▼                  ▼
                                                  Grafana      Streamlit console     Ops agent (LLM)
                                               KPIs, health   approve / correct /   read-only tools,
                                                              close (human only)    cited answers

MLflow: every detector/classifier run, the model registry, and the promotion gate
```

## Components

| Component | Folder | Input → Output | Spec |
|---|---|---|---|
| Replay producer | `src/producer/` | Milan files → Kafka `telemetry.raw`, keyed by `(cell_id, interval_start)`; configurable speed-up | 02 |
| Fault injector | `src/producer/` | Seeded faults applied to the replay → ground-truth log (never read by detectors) | 02, 09 |
| Kafka | `infra/` | Telemetry and alarm topics; malformed messages → dead-letter topic | 02 |
| Raw store | `infra/` | Raw telemetry in Postgres before processing, so any incident can be re-derived | 02 |
| Spark streaming job | `src/streaming/` | `telemetry.raw` → windowed features → promoted detector → Kafka `alarms` + Postgres; checkpointed | 03 |
| Detector | `src/models/` | Candidates tuned offline with Optuna under ≤ 1 false incident/day; winner promoted via MLflow | 03 |
| Correlator | `src/correlation/` | Alarms + topology graph → incidents with ranked root node | 04 |
| Classifier | `src/models/` | Incident features + noisy report → category, severity, owning team (XGBoost) | 05 |
| Ops agent | `src/agent/` | Engineer question → read-only tool calls → cited answer / root-cause draft | 06 |
| Console | `src/console/` | Streamlit: review, evidence, chat, approve/correct/close (human only) | 07 |
| Dashboards | `infra/` | Grafana: network KPIs, alarms vs. incidents, model health, system health | below |
| MLOps | `infra/`, `src/models/` | MLflow tracking, registry, promotion gate, rollback | 03, 05 |

### Grafana dashboards (planned)
1. Network KPIs with fault and incident markers
2. Alarm storm vs. incidents (compression)
3. Model health: false alarms/day, detection delay, drift
4. System health: Kafka lag, dead-letter counts, Spark batch time, LLM calls/tokens vs. budget, dead-detector alert

## Definition of done — v1

*Moved here from `PROJECT.md` on 2026-11-22; content unchanged.* Set on 2026-11-14 for the re-scoped project, before any build. Changing a bar later requires recording the reason next to it. How each bar is measured: `09-evals.md`.

- Detect **≥ 90%** of injected faults in the test weeks
- Median detection delay **≤ 2 intervals** (20 min of data time); **≤ 1 false incident per simulated day** across the whole network (all three numbers always reported together, with the days of data they were measured on)
  - *2026-11-25 (Rule 5 note; bar unchanged):* "median" is the **Kaplan–Meier** median of time-to-detection, with missed faults right-censored, reported with its 95% CI (`specs/09-evals.md`; `DECISIONS.md` 2026-11-25). Reason: a median over detected faults only is biased low.
- Root cause: correct root node ranked **#1 in ≥ 80%** of multi-cell incidents; alarm-to-incident compression ratio reported
- Incident mislabel rate **≤ 10%**, reported per category, on test weeks and unseen report templates
- The promoted detector beats the simplest baseline (seasonal z-score) on the validation objective; the comparison table is in the README
  - *2026-11-27 (Rule 5 note; bar changed by the user):* the promotion gate no longer compares a candidate with the z-score; it compares it with the **incumbent** champion: promotable only at **≤ 1 false incident/day** on validation **and** with **more faults caught** than the incumbent (the first champion needs the cap only). Reason: the z-score is now one more tuned candidate (feasible since Step 6d), not a fixed floor; the bar that matters for each later model is "better than what runs now". The z-score comparison table stays in the README as a report, not a gate (validation, Step 6d: autoencoder 41/57 at 0.29/day vs z-score 37/57 at 0.86/day). `DECISIONS.md` 2026-11-27.
- Ops agent: **≥ 80%** correct on a fixed eval set of ≥ 20 investigation questions, every answer citing evidence; 100% of close/escalate/re-route actions blocked without human approval (tested)
- One command from a fresh clone reproduces the full demo, after the documented one-time manual data download *(changed 2026-11-14: Harvard Dataverse requires a guestbook form with an email for every download, so the download can't be automated without sending personal details)*; every reported number traces to a data snapshot, config, seed, and model version in MLflow; a dead detector alerts; known limits (including all synthetic components) are written in the README; demo video, screenshots, and the engagement write-up are in the repo

## Definition of done — Milestone 10 (meshed transport topology, stretch)

*Set on 2026-12-23 by the user, before any Milestone 10 code (Rule 5). The v1 bars above and their test-week numbers stay unchanged as the **tree-topology** results (commit `0b18b60`). Milestone 10 is measured on the **validation weeks only** (Rule 7), with `detector` v1 and its threshold unchanged. The transport layer, its capacities, reroute latency and congestion are SYNTHETIC or MODELED (Rule 9).*

Every fault's ground truth carries an **impact**: `isolated` (some site has no path to the core), `degraded` (no site isolated, but congestion or a large reroute delay) or `none` (rerouted around). **Every result prints both denominators**, impact faults (`isolated` and `degraded`, each shown) and no-impact faults, and never adds them into one rate.

*2026-12-23 (Rule 5 note; values unchanged, the user's decision):* **every fault type counts** toward these bars, not only transport faults. Impact is recorded by each fault's modeled effect: `isolated` = cells lost service (a site cut off from the core, or a cell or site down), `degraded` = cells affected with service kept (congestion, a config push, a large reroute delay, or congestion from rerouted traffic), `none` = no visible service effect: no cell lost service, nothing over capacity, and no reroute delay reaching the degraded threshold (the confirmed load model's "otherwise"; a small reroute delay may remain, e.g. latency × 1.1). *Wording corrected 2026-12-23 (Step 4): it first said "no cell affected", which the load model never meant; no value or bar changed.* Reason: the definition above fits transport faults only, and every fault needs an impact for the two denominators. `DECISIONS.md` 2026-12-23.

| Bar | Value | Reported as |
|---|---|---|
| Detection, impact faults | `isolated` ≥ 90%; `isolated` + `degraded` ≥ 70% | each group and combined, per fault type |
| Median detection delay (Kaplan–Meier), impact faults | ≤ 2 intervals | `isolated` and `degraded` separately, with 95% CI |
| No-impact faults | no incident matched for ≥ 90% | `c/C no-impact faults`; a matched incident is listed, never counted as a detection |
| False incidents per day (no fault behind them) | ≤ 1.0 | per day, with the days; incidents on no-impact faults on their own line |
| Root cause, multi-cell incidents of impact faults | failed node or link #1 ≥ 85% | `isolated` and `degraded` separately, plus #1–2 |
| Compound faults (two overlapping link cuts) | both links in the top 3 ≥ 70% | `d/D compound faults` |
| Mislabels, incidents of impact faults | ≤ 10%, per category | per category, plus `no_fault` on false incidents |

Also: `make detect-check` and `make correlate-check` on 2013-12-03 MATCH on the meshed topology; every report logs the topology version and the transport calibration in MLflow.

**Not comparable with the tree numbers.** v1 (validation: 41/57 detected at 0.29 false incidents a day, root #1 94.7%; test: 61/73, 1.59 a day, 94.0%) was measured on a tree, where every fault had an effect. On the mesh some faults are rerouted around and matter less **by design**, the fault schedule is new and the fault types differ. M10 rates are therefore not better or worse than v1, only different. Like v1's validation numbers, they are optimistic: the correlator is tuned on the same weeks.

## Definition of done — Milestone 11 (twins, labels and congestion on the mesh, stretch)

*Set on 2026-12-25 by the user, before any Milestone 11 code (Rule 5). Milestone 10's bars and its three misses (root #1 isolated 21/26, KM delay degraded 14, mislabels per category) stay reported as they stand; nothing below rewrites them.*

**Where it is measured.** On a **hold-out validation schedule**: the validation weeks with a fresh injector seed (20131211), generated once and read **twice only**, for the baseline (Milestone 10 code, bar numbers only) and for the judgment (Milestone 11 code). Tuning, the classifier gate and correlator settings keep the Milestone 10 validation schedule (seed 20131210). Test weeks are not touched (Rule 7). Faults, the dying-gasp signal, its rates and the hold-out are SYNTHETIC (Rule 9). Every result is reported beside the baseline on the same hold-out, never beside Milestone 10's numbers on another schedule.

The Milestone 10 bars apply, measured on the hold-out, with two changes:

| Bar | Value | Reported as |
|---|---|---|
| Median detection delay (Kaplan–Meier), impact faults | ≤ 2 intervals **per fault type**: instant faults counted from onset; `config_push` counted from **full effect** (onset + ramp − 1) | per type, with 95% CI; the onset-counted delay still printed beside |
| Mislabels, incidents of impact faults | ≤ 10% per category **with ≥ 10 incidents**; smaller categories (and `no_fault` on false incidents, if under 10) **pooled**, ≤ 10% on the pool | per category as before, plus the pool with its Wilson 95% CI |

*Reasons (`DECISIONS.md` 2026-12-25).* Delay: a config push ramps over 3–6 intervals, so its first interval carries a sixth to a third of its effect and is invisible by design; the Milestone 10 bar mixed 11 ramped pushes with 8 instant congestions, and even with every congestion caught at once its median was 6. Mislabels: at 5–6 incidents a 10% bar per category demands zero errors and turns on a single case.

**Fix criteria, fixed before any code** (each fix judged against the baseline on the hold-out; a fix that fails is removed before the milestone closes):
- Dying gasp: kept if root #1 on isolated faults gains **≥ 2**.
- Constraint fallback: kept if overall mislabels fall by **≥ 2** and no category rises by more than 1.
- Change flag: kept if the classifier passes its gate.
- Congestion union member: kept if it catches **≥ 2 more** congestion faults, false incidents stay ≤ 1.0 a day, and the detector stays within its memory budget.

**Outcome (2026-12-29, the user closed the milestone as done with three bars not met; no bar was changed after the results).** On the hold-out (0a02cdb8), against its baseline: dying gasp kept (root #1 isolated 21/27 -> 24/27, bar met), change flag kept (mislabels 14/45 -> 7/45; its gate on the tuning schedule f76096d0: 12/49 vs the signature baseline 16/49), constraint fallback dropped and removed (7/45 -> 8/45); the congestion member was dropped before the hold-out (refused by the gate on f76096d0: 1.64 false incidents a day > 1.0). **Not met on the hold-out:** delay from full effect for `config_push` (5 [4, n/a]) and `congestion` (never reached, 0/6 detected), and the pooled smaller-category mislabels (6/23, 26.1%; `no_fault` 5/5). Milestone 10's misses on f76096d0 stay as reported. Numbers and runs: `evals/results-log.md`.

## Definition of done — Milestone 12 (the three bars Milestone 11 left unmet, stretch)

*Set on 2026-12-30 by the user, before any Milestone 12 code (Rule 5). Milestone 11's three misses (`config_push` delay from full effect 5, congestion never reached 0/6, pooled smaller-category mislabels 6/23 with `no_fault` 5/5) stay reported as they stand; nothing below rewrites them.*

**Where it is measured.** On a **new hold-out validation schedule**: the validation weeks with a fresh injector seed (20131212), generated once and read **twice only**, for the baseline (the code at 83c78fc, bar numbers only) and for the judgment (Milestone 12 code). Milestone 11's hold-out (seed 20131211, 0a02cdb8) is used up and not read again. Tuning, the gates and correlator settings keep the tuning schedule (seed 20131210, f76096d0); feasibility checks use the train schedule (seed 20131111) or the tuning schedule, never the hold-out. Test weeks are not touched (Rule 7). Faults, the hold-out and any MODELED feature are SYNTHETIC or MODELED (Rule 9). Every result is reported beside the baseline on the same hold-out.

**The bars:** Milestone 11's, **unchanged**, measured on the new hold-out, plus one **guard**:

| Guard | Value | Reported as |
|---|---|---|
| Real-fault incidents labeled `no_fault` | **≤ 1** on the hold-out | the count, beside the pooled mislabels |

*Reason for the guard (`DECISIONS.md` 2026-12-30).* A false alarm that keeps a fault label costs an engineer a look; a real outage labeled a false alarm can be dismissed. Three earlier attempts at `no_fault` failed on this point (the signature rule switched off in Milestone 4, a confidence abstain rejected in Milestone 11, the agent's rule-out-every-type change on 2026-12-30, which called 3 real outages false alarms), so the guard keeps a `no_fault` fix from trading the first error for the second.

**Fix criteria, fixed before any code** (each fix is checked for feasibility on the train or tuning schedule first and not built if the check fails; then judged against the baseline on the new hold-out; a fix that fails is removed before the milestone closes, and its bar is recorded as not met):
- **Config_push trend feature** (*method changed to a latency rule member by the user on 2026-12-30, after the feasibility check and before anything was built or fitted: the check passed, but the detector already has a latency feature that separates better; the keep criterion below is unchanged*)**:** built only if a push's KPI change separates from normal rows before full effect (median fault peak > normal p99.9, the Milestone 2 Step 6d test). Kept if the `config_push` delay from full effect falls by **≥ 1 interval**, false incidents stay **≤ 1.0 a day**, and the detector stays within its memory budget.
- **Congestion against its site neighbors:** built only if a cell's load against its site neighbors at the same interval separates congestion from normal busy rows (same test). Kept if it catches **≥ 2 more** congestion faults, false incidents stay **≤ 1.0 a day**, and memory stays within budget. If it fails, congestion is recorded as a known limit (three methods tried). *Outcome 2026-12-30: separates on the train schedule, but an offline gate trial on the tuning schedule gave 3.43 false incidents a day; not built, congestion is a known limit.*
- **`no_fault` as a learned class:** built only if the train weeks hold **≥ 20** false incidents and, on the tuning schedule, the 6-class model labels **≤ 1** real incident `no_fault`. Kept if the pooled smaller-category mislabels fall by **≥ 2**, no category rises by more than 1, and the guard holds. *Outcome 2026-12-30: 3 false incidents on the train weeks; not built.*

Order: the two detector fixes before the classifier fix, because the classifier learns from the detector's incidents.

**Outcome (2026-12-30; no bar or criterion was changed after the results).** On the hold-out (1b9391e5), against its baseline: latency rule member kept (`config_push` delay from full effect 12 -> 0, bar met; 0.29 false incidents a day); the congestion and `no_fault` fixes not built. **Not met:** congestion delay (0/10 caught), pooled mislabels (12/43), and root #1 on degraded faults (4/7, met at the baseline with 7/7). The guard holds (0/39). The keep criterion did not cover ranking or labels, where the regressions are. The user closed the milestone with these three bars not met. Diagnosed afterwards on 160 fresh validation schedules (no verdict changed): the ranking and labeling regression is real but smaller than the hold-out showed, and comes from config pushes merged with another fault. Details: `evals/results-log.md`.

## Definition of done — Milestone 13 (incidents with two faults, stretch)

*Set on 2026-12-30 by the user, before any Milestone 13 code (Rule 5). Earlier milestones' bars, misses and verdicts stay as recorded; nothing below rewrites them.*

**Why.** The correlator gives one root per incident. When two unrelated faults share an incident, its candidates start at their common ancestor, so a failed cell or site is usually not on the list at all. On 160 SYNTHETIC validation schedules, 12.0% of the incidents of impact faults hold two or more (825 of 6,899) and they cause 40.8% of the wrong #1 roots (503 of 1,232).

**Where it is measured.** On **160 fresh validation schedules** (injector seeds 910001-910160, same days and injector config), generated and read **once**, for the judgment. Building and tuning use the development schedules (seeds 900001-900160, already seen in the Milestone 12 diagnosis). The baseline (the code at 5943b92) and the new code run on the same schedules in one run. Test weeks and the used-up hold-outs are not read (Rule 7). How faults are counted: `09-evals.md`.

| Bar | Baseline (development schedules) | Required on the judgment schedules |
|---|---|---|
| Shared faults, root #1 | 27.9% (502/1,802) | **≥ 60%** |

*Reason for 60%:* one root per incident caps this at about 45%, so it can only be met by separating the faults.

| Guard | Baseline (development schedules) | Limit |
|---|---|---|
| Single faults, root #1 | 89.6% (4,384/4,893) | falls by ≤ 1 point |
| Single faults matched by 2 or more incidents | 18.8% (920/4,893) | rises by ≤ 1 point |
| Single faults, main incident labeled right | 89.2% (4,365/4,893, `classifier` v8) | falls by ≤ 1 point |
| False incidents per day | 0.34 | ≤ 1.0 |

*2026-12-30 (Step 1, Rule 5 note; no bar, guard or limit changed):* the user changed the tie rule before anything was judged: between incidents holding equally many of a fault's cells, the main one is the one **opened first**, not the one with the lower ID. Reason: IDs are hashes that change with the run and the correlator version, so the lower ID was a coin toss (about 11% of single faults have such a tie). The baseline is `make many-schedules`' (run f000aa3f); first recorded from a one-off script as 490, 4,390 and 4,386.

*2026-12-30 (Step 5, Rule 5 note; no bar, guard or limit changed):* the one read of the judgment schedules crashed after 1.9 seconds, while its worker processes were starting (run 05ae1727): no schedule was generated and no number was seen. The user allowed one rerun on the same schedules, with the correlator, models and criteria unchanged; only the crash was fixed.

**The fix and its criteria, fixed before any code.** Split an incident by cause: alarms outside the best root's footprint become their own incident if those cells match a fault signature of their own.
- **Built only if**, on the development schedules, a perfect split (made with the ground truth, inside `src/evaluation/`) reaches **≥ 60%** on shared faults, and some version of the rule wrongly cuts **≤ 1%** of single-fault incidents. *Outcome 2026-12-30: met (63.0%; 0.64% cut), so it is built.*
- **Kept if** every guard holds with its whole 95% interval inside the limit, and shared faults gain **≥ 10 points** at the lower end of the interval. Kept but under 60%: the bar is recorded as not met. Otherwise the fix is removed.

**Known limit, accepted in advance:** two faults on the same cells one after the other (94 of the 677 two-fault incidents) are not split.

**Outcome (2026-12-30; no bar or criterion was changed after the results).** On the judgment schedules (run 0f321fb6): shared faults root #1 27.3% -> **67.3%, bar met**; gain +40.0 points [+37.4, +42.7]; every guard holds with its whole interval, so **the split is kept**. A second known limit came from the rule as built: faults that alarm in the same interval are not split. Reported beside it: backhaul mislabels rise from 6.5% to 13.9%, over Milestone 11's 10% bar. Details: `evals/results-log.md`.

## Definition of done — Milestone 14 (backhaul labels, stretch)

*Set on 2026-12-30 by the user, before any Milestone 14 code (Rule 5). Earlier milestones' bars, misses and verdicts stay as recorded; nothing below rewrites them.*

**Why.** Milestone 13's split raised wrong labels on backhaul incidents from 6.5% to 13.9%. The classifier is not the cause: on 160 SYNTHETIC development schedules the label is wrong in 1 of 1,138 backhaul incidents whose root is ranked #1. Of the 208 wrong labels, 158 are on leftover pieces of a failure. The largest group is neighbor sites overloaded by the rerouted traffic, which the split takes for a fault of their own.

**Where it is measured.** On **160 fresh validation schedules** (injector seeds 920001-920160, same days and injector config), generated and read **once**, for the judgment. Building uses the development schedules (seeds 900001-900160). The baseline (the code at 338c073: split on, `classifier` v7) and the new code run on the same schedules in one run. Test weeks, the hold-outs and Milestone 13's judgment schedules are not read (Rule 7). How it is counted: `09-evals.md`.

| Bar | Baseline (development schedules) | Required on the judgment schedules |
|---|---|---|
| Backhaul incidents labeled wrong | 15.3% (208/1,358) | **≤ 10%** (Milestone 11's bar, unchanged) |

*Expected in advance:* about 11.3% (147/1,297, estimated on the development schedules), so the bar will probably be missed. It is not lowered to fit; a miss is reported as a miss.

| Guard | Baseline (development schedules) | Limit |
|---|---|---|
| Shared faults, root #1 (Milestone 13's gain) | 70.2% | falls by ≤ 1 point |
| Single faults, root #1 | 89.8% | falls by ≤ 1 point |
| Single faults matched by 2 or more incidents | 19.5% | rises by ≤ 1 point |
| Single faults, main incident labeled right | 90.9% | falls by ≤ 1 point |
| Link-cut incidents labeled wrong | 13.9% (251/1,803) | rises by ≤ 1 point |
| Site-power incidents labeled wrong | 29.6% (481/1,626) | rises by ≤ 1 point |
| Config-push incidents labeled wrong | 4.1% (52/1,281) | rises by ≤ 1 point |
| Cell-outage incidents labeled wrong | 1.2% (19/1,612) | rises by ≤ 1 point |
| False incidents per day | 0.37 | ≤ 1.0 |

**The fix and its criteria, fixed before any code.** One more condition in the split: beside a failed node or link, a later part whose own #1 root matches only the congestion signature stays with the first part. No new classifier.
- **Goes to the judgment only if** it meets the keep rule on the development schedules.
- **Kept if** every guard holds with its whole 95% interval inside the limit, and the backhaul wrong-label rate falls by **≥ 1 point** at the cautious end of the interval. Kept but over 10%: the bar is recorded as not met. Otherwise the fix is removed.

**Reported, not a bar:** backhaul faults with any wrongly labeled incident, out of the faults the baseline finds. The fix also changes how many incidents there are, so the rate alone could flatter it.

**Known limits, accepted in advance:** pieces that match the config-push signature (25) or the link-cut signature (24), and main incidents named after a link because only some of the node's sites alarmed (about 35), are not fixed.

**Outcome (2026-12-31; no bar or criterion was changed after the results).** On the judgment schedules (run 897df7bb): backhaul incidents labeled wrong 14.6% -> **12.2%, bar not met**; change -2.5 points [-3.8, -1.3]; every guard holds with its whole interval, so **the rule is kept**. Its cost: a real congestion fault beside a failed node or link no longer gets an incident of its own. Details: `evals/results-log.md`.

## Definition of done — Milestone 15 (fairer labels and more realistic faults, stretch)

*Set on 2026-12-31 by the user, before any Milestone 15 code (Rule 5). Earlier milestones' bars, misses and verdicts stay as recorded; nothing below rewrites them.*

**Why.** Measured on 160 SYNTHETIC development schedules:
- **Labels:** an incident that matches several faults can be graded against the wrong one: 100 ties between fault types are decided by the lower fault ID, and 58 incidents are graded against a fault of impact `none`. At most about 170 of 1,030 wrong labels on real faults.
- **Congestion:** 842 of 1,383 congestion faults (61%) never reach their cell's capacity, and the others can carry far more than it (up to 195% on the training faults).
- **Power losses:** 29.6% of site-power incidents are labeled wrong, 457 of 481 as `link_cut`; a dying gasp was seen in 18% of those.

**A. Label matching (evaluation only).** Each alarm votes for the faults on its cell at its interval, and the most votes win; a tie goes to the fault whose onset is nearest the incident's first alarm; if fault types are still tied, the incident is **unclear**, left out of the wrong-label rate and counted beside it. The rule never reads the system's own root or label. *Changed by the user on 2026-12-31, in Step 1, before any judgment:* the plan first skipped faults of impact `none` as unable to raise an alarm. They can: they still slow their cells by 5% to 50%, and skipping them turned 52 link-cut incidents into false ones, one with 167 alarms on 80 cells.

**B. Congestion (injector, MODELED).** Demand peaks at 110-180% of the capacity, at or above it for at least 3 intervals on at least half of the root's cells, with a factor of at most 3 on normal traffic. Carried traffic stops at the capacity, or at the normal traffic if that is higher; latency and drops follow the demand.

**C. Battery alarms (SYNTHETIC; domain assumptions, not measured, fixed here and never tuned).** 70% of the sites have a battery; it lasts 30 minutes to 4 hours; the alarm "running on battery" arrives in 90% of cases; one false alarm per fault (mains returns in time). The correlator uses it as a tie-break, like the dying gasp, and the classifier as one feature.

**A and B are corrections, accepted by checks, not judged as improvements:** hand-made cases with known answers and a read of 30 changed labels (A); every congestion fault meets B's definition, and no faulty cell carries more than it allows.

**Where C is measured.** On **160 fresh validation schedules** (injector seeds 930001-930160) made with the new faults, generated and read **once**. Building uses seeds 900001-900160. The baseline (`detector` v2, `correlation/10`, `classifier` v7, blind to battery alarms) and the new code run on the same schedules in one run, graded by rule A. Test weeks, the hold-outs and earlier judgment schedules are not read (Rule 7). **The faults change, so no number is compared with an earlier milestone's.** How it is counted: `09-evals.md`.

| Bar | Baseline (development, old faults) | Required on the judgment schedules |
|---|---|---|
| Site-power incidents labeled wrong | 29.6% (481/1,626) | **≤ 10%** (Milestone 11's bar, unchanged) |

*Expected in advance:* about 12%, so the bar will probably be missed. It is not lowered to fit; a miss is reported as a miss.

| Guard | Limit |
|---|---|
| Shared faults, root #1 | falls by ≤ 1 point |
| Single faults, root #1 | falls by ≤ 1 point |
| Single faults matched by 2 or more incidents | rises by ≤ 1 point |
| Single faults, main incident labeled right | falls by ≤ 1 point |
| Backhaul, link-cut, config-push and cell-outage incidents labeled wrong, each | rises by ≤ 1 point |
| False incidents per day | ≤ 1.0 |

- **Goes to the judgment only if** it meets the keep rule on the development schedules.
- **Kept if** every guard holds with its whole 95% interval inside the limit, and the site-power wrong-label rate falls by **≥ 5 points** at the cautious end of the interval. Kept but over 10%: the bar is recorded as not met. Otherwise the correlator's and the classifier's use of the alarm is removed.

**Reported, not a bar:** congestion detected and labeled right, unclear incidents, and every rate under the old label rule.

**Known limits, accepted in advance:** more congestion may be detected because the faults became real, not because the detector improved. C shows what such an alarm could be worth under these assumptions, not on a real network. False alarms are still never labeled `no_fault`. The agent's score stays the one measured on the old faults until a new question set is run.

**Outcome of C on the development schedules (2026-12-31; no bar, guard or limit was changed).** The keep rule was **not met** by any of the five versions measured (`evals/results-log.md`), so C does not go to the judgment and seeds 930001-930160 stay unread. Every version that cut site-power wrong labels by 5 points or more broke at least the link-cut guard. **Exception to the rule above, by the user:** the correlator's tie-break stays, although site-power wrong labels fall only from 26.8% to 25.2%. Reason: every guard holds with its whole interval, and it ranks the true root first more often (single faults 90.9% -> 92.9%, shared 70.5% -> 72.4%, development schedules only, not confirmed on unseen ones). The classifier does not read the alarm; the console tells the operator. **The site-power bar (10%) is not met.**

## Definition of done — Milestone 16 (the audit's three blind spots, stretch)

*Confirmed by the user on 2026-12-31, before anything was measured (Rule 5). The six goals of v1 do not move; earlier verdicts stay as recorded.*

**Hold-out.** Validation weeks, injector seed **20131214**, fingerprint **66fe83b0**, 57 SYNTHETIC faults (48 with impact, 9 without). Read **once**, at the judgment, with the baseline and the new version on the same alarms. The practice system (mesh, `detector` v2, `classifier` v7) is never compared with the final test (tree, v1, v4).

**Congestion is out of scope:** three methods failed. Until it is solved, the 90% detection goal is probably out of reach.

| | Expected effect | Guard | Abandon if |
|---|---|---|---|
| **1. More distinct false incidents** (goal 3) | A more honest rate, not a better one. 10 to 15 distinct events on the 28 training days, each scored by a detector that never saw its week | Control: on the 14 validation days without faults, the 4 refitted detectors raise on average at most twice as many false events per day as v2 | fewer than **20** distinct events (Milestone 12's minimum, not lowered), or on fewer than 7 days, or one cell in more than a quarter of them, or the control fails: **ranks 1 and 2 end** and the user decides; rank 3 still runs, as diagnosis |
| **2. A "no fault" answer** (goal 5) | At best 20.0% -> 12.3% wrong on the 40 audit schedules, probably less. **Even 12.3% misses the 10% goal:** progress, not success | Hold-out: **at most 1** real-fault incident called `no_fault`; root #1, detection, delay and false incidents per day unchanged | see the pass rule |
| **3. Live speed** (goals 2 and 3) | The 60-second quiet rule fires at every 10-minute update, so most faults alarming in more than one interval are split. Without it, an incident would wait 24 hours | The replay path in the same harness gives exactly the offline incidents, or the result does not count | Nothing is built here. A problem is **confirmed** if single faults with 2 or more incidents rise by more than 5 points, or the median delay to the incident exceeds 2 intervals |

**Distinct event** = false incidents that share a cell and start within an hour of each other. **Rate interval** = 95%, resampling whole days, so it covers traffic, not only faults.

**Pass rule for 2, all of it:**
1. *Weeks left out:* trained on 3 training weeks and tried on the 4th, in turn, it recognizes at least a third of the distinct false events and calls at most 1 of the real training incidents `no_fault`.
2. *Development schedules (900001-900160):* at most 0.5% of real incidents called `no_fault`, and fewer wrong labels.
3. *Hold-out, once:* at most 1 real incident called `no_fault`, and fewer wrong labels than the baseline, with counts.

Failing 1 or 2: it is abandoned and the hold-out stays unread. Failing 3: it is removed, even if wrong labels improve. Calling a real outage "no fault" is the worse mistake.

**Goal 6 is not re-measured** (the user: nothing here touches the agent); the last result stays 62/75, schedule f76096d0.

**Outcome (2026-12-31; no limit was changed).** *Ranks 1 and 2 stopped:* the control failed (3.83 times the champion's events, limit 2.0), because of a flaw in the registered threshold rule; the voice-alarm lead does not hold on other weeks (4 of 97 events). The "no fault" answer is not built, the hold-out is unread, goal 5 is unchanged. *Rank 3 confirmed:* at live speed 494 incidents become 5,138 and 96.1% of single faults are split (9 schedules); no setting fixes it. Numbers: `evals/results-log.md`.

**Live-speed fix (2026-12-31, confirmed by the user before it was built; no limit was changed).** An incident is stored at its first alarm and updated until it is final. On the same 9 schedules the live incidents equal the offline ones (494, none different), the median delay is 0.1 intervals (limit 2), 4 of 498 shown were withdrawn (0.8%, limit 5%), and one a human acted on never changes. Kept. The final-test goals do not move: they were measured on fast replays, which are unchanged.

**What the hold-out cannot show:** it shares its 14 days, and so the known false events, with the practice schedules. Only part 1 speaks about other traffic.
