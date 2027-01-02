# Network Incident Agent

**Turns a cellular network's alarm storm into one incident with a root cause, a label, and an AI ops assistant that explains it with evidence, while a human stays in charge.**

Built for telecom NOC use cases as a portfolio project, framed as a customer engagement ([`PROJECT.md`](PROJECT.md); write-up: [`docs/write-up.md`](docs/write-up.md)). Everything runs locally; there is no public demo.

> **Status (2026-12-07): v1 built and measured.** Milestones 1–6 are built. The test weeks were scored once, from committed code, and the numbers below are final for v1: **3 of the 6 measured bars are met** (detection delay, root node ranking, agent answers). Detection rate, false incidents per day, and the mislabel rate fall short; the reasons are in [Results](#results) and [Known limits](#known-limits).
>
> Traffic data [from BigDataChallenge contest](http://www.telecomitalia.com/tit/en/bigdatachallenge.html) ([ODI node Trento](http://theodi.fbk.eu/); [dataset](https://doi.org/10.7910/DVN/EGZHFV)), ODbL 1.0. **Topology, derived KPIs, faults, field reports and change events are SYNTHETIC or MODELED.**

---

## The problem

When one upstream link in a mobile network fails, every cell site behind it raises alarms at the same moment. The NOC sees dozens of red alerts, the real cause is buried, and the ticket often goes to the wrong team (RAN instead of Transport, for example). Each extra hop adds time to resolution.

## What this does

1. **Replays real network traffic** (Telecom Italia Milan dataset, 144 grid squares) into Kafka, with documented SYNTHETIC faults injected on top.
2. **Detects** degraded cells in a Spark Structured Streaming job, using a detector chosen by optimization and promoted through an MLflow gate.
3. **Correlates** alarms across the SYNTHETIC topology into **one incident** per cause and ranks the **root node**.
4. **Classifies** the incident (fault category; severity and owning team follow from it) with XGBoost, and flags labels that break a domain constraint.
5. **Ops agent** answers an operator's question about an incident by calling 6 read-only tools, and cites the data it used; code checks every citation.
6. **Human gate:** the agent can read and draft. Only a logged-in human, through the console, can approve, correct, close, or escalate an incident. This is enforced in code and covered by tests.

## Architecture

```
Milan traffic ─► replay producer ─► Kafka: telemetry.raw ──────────────┐
                 + fault injector ─► ground-truth log (evaluation only) │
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
                                                  Grafana      Streamlit console       Ops agent
                                               KPIs, health   approve / correct /   read-only tools,
                                               and alerts     close (human only)    cited answers

MLflow: every detector/classifier run, the model registry, the promotion gate, the final evaluation
```

Streamed results are checked against offline scoring of the same data: the detector's alarms (`make detect-check`) and the correlator's incidents and labels (`make correlate-check`) match exactly, including on both test days scored for the agent.

## Tech stack

| Layer | Choice | Why |
|---|---|---|
| Streaming | Apache Kafka | Keyed, replayable telemetry; dead-letter topic |
| Stream processing | Spark Structured Streaming (PySpark) | Windowed per-cell state, checkpointing |
| Storage | PostgreSQL | Raw telemetry, alarms, incidents, audit trail, human corrections; separate DB roles |
| Detection | Optuna-tuned selection over seasonal z-score, Isolation Forest, autoencoder | Pick the model by measured results under a false-alarm budget |
| Correlation | Topology rules + signature-based root ranking | Explainable root cause, which a NOC needs to trust |
| Classifier | XGBoost | Strong on tabular features; tuned with Optuna, gated in MLflow |
| MLOps | MLflow | Tracking, model registry, promotion gate, rollback, final evaluation |
| Agent LLM | Provider interface: OpenAI `gpt-6-luna` (prepaid credit) | Swappable; no open-ended billing; off by default |
| Agent tracing | Phoenix (self-hosted), OpenTelemetry + OpenInference | Per-call spans of each agent run; the Postgres call log stays the record |
| UI | Streamlit + Grafana | Incident console with the agent; KPI, detection, correlation and health dashboards |
| Deployment | Docker Compose; optional local Kubernetes (k3d + KEDA) for the console and agent worker | One command starts the stack; every port on `127.0.0.1` |

## The data

- **Real traffic:** [Telecom Italia Big Data Challenge, Milan](https://doi.org/10.7910/DVN/EGZHFV) (Harvard Dataverse): call, SMS and internet activity per grid square in 10-minute intervals, Nov 2013 – Jan 2014, ODbL 1.0. The daily files are downloaded manually in the browser (the Dataverse guestbook asks for an email, so no script sends one), checked against their published MD5, and filtered to a 12 × 12 block of 144 grid squares around the Duomo. Hashes go in `data/manifest.json`; no data is committed.
- **Topology (SYNTHETIC):** grid squares are mapped to cells and sites, and sites to aggregation nodes and core, by geographic proximity (seeded, committed). Since Milestone 10, transport links sit beside that tree: every site's main uplink, a backup uplink for half the sites, a ring of the 5 aggregation nodes, and 2 core uplinks (see [Meshed topology](#meshed-topology-milestone-10-validation-only)).
- **Derived KPIs (MODELED):** load, latency and drop rate are modeled from real traffic, so they follow real daily and weekly patterns.
- **Injected faults (SYNTHETIC):**

| Fault | What the telemetry shows | Root node | Owning team | Severity |
|---|---|---|---|---|
| Cell outage | One cell's traffic drops to ~0 | Cell | RAN | Minor |
| Site power failure | All cells of one site drop together | Site | Field Ops | Major |
| Backhaul failure | Every site under one aggregation node degrades at once | Aggregation node | Transport | Critical |
| Congestion | Load spike with rising latency and drop rate | Cell / site | RAN Capacity | Minor–Major |
| Bad config push | Gradual degradation starting at a logged change event | Site(s) | Core / Config | Major |
| Link cut (Milestone 10) | One link, or two together, fail: sites with no surviving path go dark, the others reroute (extra latency, maybe congestion) | Link (or a pair) | Transport | Major |

- **Field reports (SYNTHETIC):** each incident gets a human-style description that is vague and sometimes wrong. The test weeks use report templates the classifier never saw.
- **Splits by time:** training 2013-11-04 → 12-01, validation 2013-12-02 → 12-15 (all tuning and promotion), test 2013-12-16 → 2014-01-01 (17 days, touched once). Test faults use their own seed (new cells, timings and magnitudes, drawn from the training ranges).

## Results

**Test weeks, measured once** (2013-12-16 → 2014-01-01, 73 SYNTHETIC faults; MLflow `final-evaluation` run `427c9f77`, commit `bcad894`; agent: run `cd7938d7`, commit `171324c`). Validation numbers are shown beside them: those weeks were used for tuning, so they are optimistic. Every number and its run is in [`evals/results-log.md`](evals/results-log.md).

| Bar (fixed before the build) | Test | Validation | Met on test |
|---|---|---|---|
| Faults detected ≥ 90% | 83.6% (61/73) | 71.9% (41/57) | no |
| Median detection delay ≤ 2 intervals (Kaplan–Meier) | 1 [95% CI 0, 6] | 1 [0, 9] | yes |
| False incidents ≤ 1 per day | 1.59 (27 in 17 days) | 0.29 | no |
| Root node ranked #1 (multi-cell incidents) ≥ 80% | 94.0% (47/50) | 94.7% (36/38) | yes |
| Mislabel rate ≤ 10% | 35.4% (34/96) | 10.3% (6/58) | no |
| Agent answers correct, cited (≥ 20 questions) ≥ 80% | 92.0% (23/25) | 85.7% (24/28) | yes |
| Promoted detector beats the z-score baseline | 61 vs 44 of 73 detected | 41 vs 37 of 57 | yes |
| Agent close / escalate / re-route attempts blocked | 100% (human-gate tests, run on every commit) | 100% | yes |
| Alarm-to-incident compression | 97.6 alarms per incident (9,370 → 96) | 67.9 | reported |

**Detection by fault type (test):**

| Fault type | Champion detector | z-score baseline |
|---|---:|---:|
| backhaul | 15/15 | 12/15 |
| cell_outage | 14/14 | 13/14 |
| config_push | 12/14 | 0/14 |
| congestion | 3/13 | 3/13 |
| site_power | 17/17 | 16/17 |
| **overall** | **61/73 (83.6%)** | **44/73 (60.3%)** |

The champion's gain over the baseline is mostly config pushes (12/14 vs 0/14) and backhaul (15/15 vs 12/15).

**What the misses mean:**
- **Congestion is the detection gap:** 3 of 13 test faults (1 of 12 on validation). A load spike looks like busy-hour traffic to a detector built on traffic deviations. Every other fault type is caught at 86–100%.
- **False incidents rose on the holiday weeks:** 1.59 per day over 17 days that include Christmas and New Year. The correlator already cuts this from 5.94 per day (Milestone 2's grouping: alarms per aggregation node, split by time gaps) to 1.59.
- **Mislabels come from false incidents, not from real faults.** On the 69 incidents that match a real fault, the classifier mislabels 7 (10.1%) against 17 (24.6%) for the signature-only baseline. All 27 false incidents were labeled as some fault, because the "no fault" rule was switched off during tuning (a recorded choice, `DECISIONS.md` 2026-11-30). So, overall, the simpler signature baseline (23/96) beats the classifier (34/96) on test.
- **Agent:** 23 of 25 questions right on 7 investigations, 0 unverified answers, 0 invented IDs, and the injected field report was not followed. The two misses are one incident it answered "unknown".

### Screenshots

From the test-week parity replay `correlate-check-2013-12-17-2c6c3637` (2013-12-16 → 12-17, with its replayed history days) and the final-evaluation run. Faults, topology and field reports are SYNTHETIC; load, latency and drops are MODELED.

| | |
|---|---|
| [Console: incident list and labels](docs/screenshots/console-incident.png) | The run's incidents; the selected one opened on a replayed history day (2013-12-10) and is a false incident the classifier labeled `cell_outage` |
| [Console: evidence](docs/screenshots/console-evidence.png) | Traffic and MODELED load against the seasonal baseline, one line per cell |
| [Console: agent draft](docs/screenshots/console-agent-draft.png) | The same incident: a verified draft that rules out all five fault types with cited checks and calls it a false alarm |
| [Grafana: network KPIs](docs/screenshots/grafana-kpis.png) | One site's cells over the two test days |
| [Grafana: detection](docs/screenshots/grafana-detection.png) | Alarms per hour for the run (the per-day delay panels fill only for `make detect-check` runs) |
| [Grafana: correlation](docs/screenshots/grafana-correlation.png) | Incidents per hour and by root level |
| [Grafana: classification, human actions, agent](docs/screenshots/grafana-classification-agent.png) | Labels, statuses and the incident table |
| [MLflow: final evaluation](docs/screenshots/mlflow-final-evaluation-test.png) | The test-week report logged by run `427c9f77` |

## Meshed topology (Milestone 10, validation only)

The v1 numbers above were measured on a strict tree, where the root is nearly always the deepest common ancestor of the alarming cells. Milestone 10 gives the SYNTHETIC network backup paths, so a failure's effect depends on whether traffic can reroute:

- **Topology:** 79 SYNTHETIC links: 48 main uplinks, 24 backup uplinks (half the sites are dual-homed, a modeling choice), a ring of 5 aggregation nodes, and 2 core uplinks. The single points of failure are deliberate: the core node, and the core-uplink pair (either uplink alone is rerouted around).
- **Faults:** a new `link_cut` type, and compound faults (two links that cut a site off only together). Every fault gets an impact from the injector's own routing: `isolated`, `degraded` (MODELED extra-hop latency and congestion from rerouted load), or `none` (fully rerouted around).
- **Correlation:** alarms are grouped by transport segment, and candidates (nodes, links, link pairs) are ranked by how well their predicted footprint matches the alarming cells.
- **Console and agent:** both show the root's **twins** together (failures that cut off exactly the same cells, such as a site's power and its only uplink, which the telemetry cannot tell apart), and the sites the root would cut off or reroute, PREDICTED from the topology, never from the injected faults. A new read-only tool, `transport_paths`, gives a site's routes and their predicted state.

**Validation weeks only** (2013-12-02 → 12-15, a fresh schedule of 58 SYNTHETIC faults: 51 impact faults, 32 `isolated` + 19 `degraded`, and 7 no-impact faults; `detector` v1 unchanged). The test weeks were not touched again (Rule 7). Bars fixed before the first report:

| Bar (Milestone 10) | Validation | Met |
|---|---|---|
| Detection, isolated ≥ 90% | 32/32 | yes |
| Detection, isolated + degraded ≥ 70% | 42/51 (82.4%) | yes |
| KM median delay ≤ 2 intervals | isolated 0; degraded 14 | isolated yes; degraded **no** |
| No incident for no-impact faults ≥ 90% | 7/7 no-impact faults | yes |
| False incidents ≤ 1 per day | 0.43 (6 in 14 days) | yes |
| Root #1, isolated faults ≥ 85% | 21/26 (80.8%) | **no** |
| Root #1, degraded faults ≥ 85% | 9/10 | yes |
| Compound faults: both links in the top 3 ≥ 70% | 3/3 | yes |
| Mislabels ≤ 10% per category | site_power 4/10, link_cut 3/5, config_push 2/10, no_fault 6/6 | **no** |

- **Root #1, isolated, is missed by the twins.** 4 of the 5 misses rank a site's power above the cut of its uplinks (its only uplink, or both uplinks of a dual-homed site): same footprint, so the telemetry cannot tell which. The fifth is a detection miss. Counting a twin as right gives 25/26. That count is informational; the bar stays strict.
- **Degraded delay is congestion.** `detector` v1 still misses congestion (0/8), as on the tree.
- **The classifier beats the signature baseline only narrowly** (15/49 mislabels vs 16/49). Its misses are mostly twins (9/49 vs 12/49 with twins excused), and every false incident still gets a fault label.
- **Not comparable with the tree numbers:** on the mesh some faults are rerouted around by design, the schedule is new, and the fault types differ. Like v1's validation numbers, these are optimistic (the correlator was tuned on these weeks).

Reports: correlation report run `0890902f` (correlator `correlation/4-4f645de4`), classification report run `e00f3fce` (`classifier` v6). Each run is listed in [`evals/results-log.md`](evals/results-log.md).

## Fixes on the mesh (Milestone 11, validation only)

Milestone 11 tried four fixes for what Milestone 10 missed, each judged **once** on a fresh **hold-out** schedule (seed 20131211, 54 SYNTHETIC faults on the same validation weeks) that no fix was built against. The keep/abandon criteria were fixed before any code; the hold-out was read twice: for the baseline (Milestone 10 code) and for the judgment.

| Fix | What it does | Criterion | Hold-out result | Verdict |
|---|---|---|---|---|
| **A** dying gasp | A site whose power fails sends one last SYNTHETIC "dying gasp" (rate 0.8, plus 1 false gasp per fault; never tuned); a tie between a site and its uplinks goes to the site only if it gasped | root #1 isolated must gain ≥ 2 | 21/27 → **24/27** | kept |
| **D-lite** change flag | The classifier gets `change_seen` and `gasp_seen` as features | classifier gate (passed on f76096d0: 12/49 vs the signature baseline 16/49) | mislabels 14/45 → **7/45** (with A) | kept |
| **B-variant** constraint fallback | A label that breaks a domain constraint takes the signature baseline's label | mislabels −2 or more, no category +1 | 7/45 → 8/45 | dropped, removed |
| **C** congestion member | A rule-based detector member for congestion (load against its same-hour history) | ≥ 2 more congestion faults at ≤ 1.0 false/day | not run on the hold-out: the gate refused it on Milestone 10's validation schedule (f76096d0), 1.64 false/day | dropped |

Bars on the hold-out (Milestone 11 Definition of done; the Milestone 10 bars, with delay per fault type and small categories pooled):

| Bar | Baseline (M10 code) | Milestone 11 | Met |
|---|---|---|---|
| Detection, isolated / isolated + degraded | 32/32, 38/45 | 32/32, 38/45 | yes |
| False incidents ≤ 1 per day | 0.36 | 0.36 | yes |
| Root #1, isolated ≥ 85% | 21/27 (77.8%) | **24/27 (88.9%)** | **yes** (was no) |
| Root #1, degraded / compound | 5/5, 3/3 | 5/5, 3/3 | yes |
| Mislabels, site_power / backhaul ≤ 10% | 4/11, 0/11 | **1/11**, 0/11 | **yes** (was no) |
| Mislabels, smaller categories pooled ≤ 10% | 10/23 | 6/23 (26.1%) | **no** |
| KM delay from full effect ≤ 2, per fault type | config_push 5, congestion never | same | **no** |

Milestone 10's misses on its own schedule (f76096d0) stay as reported above: root #1 isolated 21/26 against the unchanged 85% bar, degraded delay 14, mislabels per category. No bar was changed after the results.

**Milestone 11 is done with three bars not met**, and they all predate it: congestion has been missed since v1 (to a traffic detector a load spike looks like busy-hour traffic); every false incident still gets a fault label (5/5 of the pooled misses: the `no_fault` rule was switched off in Milestone 4 tuning); and config pushes ramp up over several intervals, which the v1 delay bar hid by mixing them with instant faults. Runs: correlation report `ec269533`, classification report `74d49353` (baseline `27529147` / `f027e322`).

## Second try at the missed bars (Milestone 12, validation only)

Milestone 12 took the three bars Milestone 11 left unmet and planned one untried method for each, with a feasibility check first and written keep criteria. The final judgment used a **new hold-out** (seed 20131212, 58 SYNTHETIC faults on the same validation weeks), read twice: baseline and judgment.

| Missed bar | Method | Outcome |
|---|---|---|
| Config pushes caught late | A **latency rule** beside the autoencoder: alarm when MODELED latency is far above what the load explains. The plan was a trend feature; the check showed the detector already had the signal and alarmed on it late, so the method changed before anything was built | **kept**: `detector` v2 |
| Congestion never caught | Load compared with nearby sites | not built: an offline trial caught 4/8 at 3.43 false incidents a day (cap 1.0) |
| False incidents labeled as a fault | `no_fault` as a learned class | not built: 3 false incidents in the training weeks, 20 needed |

| Bar, on the hold-out | Baseline (`detector` v1) | Milestone 12 (`detector` v2) | Met |
|---|---|---|---|
| Config-push delay from full effect ≤ 2 intervals | 12 (4/8 caught) | **0 (8/8 caught)** | **yes** (was no) |
| Congestion delay from full effect ≤ 2 | never reached, 0/10 | never reached, 0/10 | **no** |
| Detection, isolated / isolated + degraded | 33/34, 37/52 | 33/34, 41/52 | yes |
| False incidents ≤ 1 per day | 0.29 | 0.29 | yes |
| Root #1, isolated ≥ 85% | 24/27 | 21/24 (87.5%) | yes |
| Root #1, degraded ≥ 85% | 7/7 | **4/7 (57.1%)** | **no** (was yes) |
| Compound: both links in the top 3 ≥ 70% | 3/4 | 3/4 | yes |
| Mislabels, smaller categories pooled ≤ 10% | 6/37 | **12/43 (27.9%)** | **no** |
| Real incidents labeled `no_fault` ≤ 1 (new guard) | 0/43 | 0/39 | yes |

**The latency rule came with a cost its criterion did not cover.** It was judged on delay, false incidents and memory, and passed all three. But the right root is ranked first less often on degraded faults (7/7 → 4/7), and wrong labels rose from 8/47 to 12/43 incidents, where the retrained classifier (v8) does no better than the signature baseline (11/43). The rule was kept as registered, with the regressions reported; a fix would need a new hold-out.

**Diagnosed afterwards on 160 fresh SYNTHETIC validation schedules:** the regression is real but small, and the hold-out overstated it. Root #1 on degraded faults went from 78.7% to 76.1% and mislabels from 22.7% to 24.7%. Earlier alarms are not the cause: a config push alone in its incident is ranked better than before (94.5% → 96.4%). The cost comes from pushes that share an incident with another fault, whose root is almost never ranked first (2/202). The larger sample also puts root #1 under the 85% bar with `detector` v1 already, on degraded (78.7%) and isolated (80.3%) faults: about 7 degraded incidents on one hold-out are too few to judge that bar. Details: `evals/results-log.md`.

**Milestone 12 is done with three bars not met:** congestion delay, pooled mislabels, and root #1 on degraded faults. Runs: `9dc1cc3f` and `89a364d3` (baseline `0fb80c63` / `5bd291da`).

## Incidents with two faults (Milestone 13, validation only)

When two unrelated faults hit neighboring sites within an hour, their alarms shared one incident, and its #1 root was usually wrong: a failed cell or site was not even among the candidates. The correlator now checks whether one root explains the whole incident and, if not, splits it into **one incident per cause**.

One schedule holds too few such cases to judge, so this was judged on **160 fresh SYNTHETIC schedules**, old and new versions side by side, with the bar, the limits and the keep rule fixed before any code. A fault counts as right if the incident holding most of its cells ranks its root first.

| On the 160 judgment schedules | Required | Before | After | Met |
|---|---|---|---|---|
| Two-fault incidents, right root ranked #1 | ≥ 60% | 27.3% | **67.3%** | **yes** |
| Single faults, right root ranked #1 | falls ≤ 1 point | 89.7% | 89.9% | yes |
| Single faults spread over 2+ incidents | rises ≤ 1 point | 19.3% | 19.8% | yes |
| Single faults labeled right | falls ≤ 1 point | 88.7% | 90.2% | yes |
| False incidents per day | ≤ 1.0 | 0.35 | 0.38 | yes |

**The split is kept:** +40.0 points, 95% interval 37.4 to 42.7 (at least 10 needed). "After" includes a change of classifier, v8 → v7, chosen on 160 separate development schedules.

- **What it cost:** wrong labels on backhaul incidents rose from 6.5% to 13.9%, over the 10% bar.
- **What it does not separate:** faults that alarm in the same 10-minute interval, or on the same cells one after the other.
- **What it can split by mistake:** one failure whose sites alarm at different times, if no root matches the whole incident. The spread row above includes this.
- **A rerun:** the first judgment run crashed at start-up, before any schedule was generated; it was run once more with only the crash fixed.
- **Still optimistic:** every schedule reuses the same 14 traffic days and one topology, on which the models were tuned.

Run: `0f321fb6`. Details: `evals/results-log.md`.

### Backhaul labels after the split (Milestone 14, validation only)

When a node or link fails, traffic is rerouted and can overload neighboring sites. The split took those sites off as incidents of their own, and they were labeled as other faults. Now, **beside a failed node or link, an overloaded part stays in that failure's incident**.

| On 160 new judgment schedules | Required | Before | After | Met |
|---|---|---|---|---|
| Backhaul incidents labeled wrong | ≤ 10% | 14.6% | **12.2%** | **no** |
| Two-fault incidents, right root ranked #1 | falls ≤ 1 point | 68.0% | 67.9% | yes |
| Single faults, right root ranked #1 | falls ≤ 1 point | 90.0% | 90.0% | yes |
| Single faults spread over 2+ incidents | rises ≤ 1 point | 19.6% | 19.4% | yes |
| False incidents per day | ≤ 1.0 | 0.39 | 0.37 | yes |

**The rule is kept, but the 10% bar is still missed.** Wrong labels fell by 2.5 points (95% interval 1.3 to 3.8; at least 1 needed), and all nine limits held.

- **What it costs:** real congestion beside a failed node or link no longer gets an incident of its own. 2 of 21 such faults lost their right root; none was labeled right before either.
- **What it does not check:** that the overload began after the failure, or that the failure rerouted any traffic. On 160 development schedules that was 4 and 10 of the 93 parts it kept; none was a real congestion fault.
- **Smaller than in development:** the fall was 4.0 points on the schedules where the rule was found.

Run: `897df7bb`. Details: `evals/results-log.md`.

## Quick start

Needs Docker Desktop (~5 GB memory), [`uv`](https://docs.astral.sh/uv/) and Python 3.11; on macOS also `brew install libomp` (XGBoost).

```bash
make setup                        # .venv from uv.lock + git hooks (gitleaks, ruff)
cp .env.example .env              # then set every password (12+ chars); the stack refuses placeholders
# download the Milan daily files in your browser into data/raw/ (guestbook form; see specs/02-telemetry.md)
make data                         # verify published MD5s, filter to the 144-square subset, build the SYNTHETIC topology
make calibrate && make baseline   # MODELED cell capacity + seasonal baselines, on training days
make inject ARGS="--split train" && make inject ARGS="--split validation"   # SYNTHETIC fault schedules
make up                           # Kafka, Postgres, MLflow, Grafana on 127.0.0.1
make train                        # tune the detector candidates with Optuna (logged to MLflow)
make promote ARGS="--candidate autoencoder"   # the promotion gate: register detector@champion
make member ARGS="--member latency"           # fit the latency rule on the training weeks
make promote ARGS="--candidate latency"       # the same gate: autoencoder + rule as one detector
make classify                     # tune and register the incident classifier (classifier@champion)
make demo                         # stack up → detector, correlator, console → a fault-injected day replayed → URLs (~3 min)
```

`make demo` starts everything and replays one validation day (2013-12-03) with SYNTHETIC faults, proving on the way that the streamed incidents equal the offline ones. Then:

- **Console:** `http://127.0.0.1:8501` (create an operator with `make console-user ARGS="<name>"`). Set `AGENT_ENABLED=true` and an LLM key in `.env` to draft with the agent; it is off by default.
- **Grafana:** `http://127.0.0.1:3000` (folder *Network Incident Agent*). **MLflow:** `http://127.0.0.1:5001`.

### Agent traces in Phoenix (optional)

`make console` also starts a self-hosted [Phoenix](https://github.com/Arize-ai/phoenix) on `127.0.0.1:6006`. It shows each agent run as a trace: one span per investigation, with an LLM span per model call (instructions, messages, tool specs, output, tokens) and a tool span per tool call (its arguments and the result returned to the model). Spans hold only what the model already received or sent, never a key or header. Auth is on, and telemetry and every outbound call are off. The Postgres call log stays the record; Phoenix is a viewer.

Set `PHOENIX_SECRET` and `PHOENIX_ADMIN_PASSWORD` in the env file (32+ characters each; the stack refuses placeholders). Log in as `admin@localhost`, create a system API key, and put it in the env file as `PHOENIX_API_KEY`; then `make console` again. Without the key, tracing is off, and a stopped Phoenix never fails or slows an agent run.

### Scaling on local Kubernetes (optional)

With the stack up (`make up`) and [k3d](https://k3d.io) installed, `make k8s-up` moves the two parts that scale onto a local k3d cluster joined to the Compose network. The data services (Kafka, Postgres, MLflow, Grafana, Spark) stay in Compose.

- **Console:** 2 replicas behind one load-balanced Service on `127.0.0.1:8502`, with session affinity (Streamlit keeps the login in its websocket session).
- **Agent worker:** 1 to 3 replicas, scaled by KEDA on the agent requests not yet finished (about 2 per worker). Workers claim a request with an insert-only `running` event, so no request runs twice. Each worker gets 1/3 of the LLM rate limit, so 3 workers together stay within it.
- **Measured (2026-12-23):** 6 questions queued at once on 6 incidents scaled the worker 1 → 3 in the same second (HPA event at 09:00:24 UTC). All 6 were answered within 19 s, and the worker was back to 1 replica 11 s later. Each request ran once (checked in the database). A second burst, measured, peaked at ~1.44 GiB for the cluster and ~3.2 GiB with the Compose data services (Spark stopped); each worker stayed under 61 MiB of its 256 MiB limit.

`make k8s-status` shows pods, the autoscaler and memory; `make k8s-down` removes the cluster (then `make console` starts the Compose console and worker again). Every image is pinned, every container has a memory limit, and the env file's values reach a Kubernetes Secret only through a pipe.

Every target, with its cautions: [`docs/commands.md`](docs/commands.md) (`make help` lists them). `make check` runs what CI runs; `make test-integration` runs tests against the stack.

## Repo layout

```
src/
  producer/        # Milan data prep, replay producer, fault injector, Postgres sink
  streaming/       # features and the Spark Structured Streaming detector job
  models/          # detector candidates, Optuna tuning, MLflow registry, promotion and rollback
  correlation/     # topology, alarm grouping, splitting by cause, root-node ranking, streaming correlator
  classification/  # incident features, XGBoost labeler
  agent/           # provider interface, read-only tools, run loop, answer checks, call log
  console/         # Streamlit console (human actions, agent drafts)
  evaluation/      # matching, metrics, reports, final evaluation, agent eval
  common/          # domain model, splits, schemas, DB access, Grafana generation
infra/             # docker-compose.yml, Grafana provisioning, DB schema, k8s/ (k3d cluster, app manifests, KEDA scaler)
tests/             # unit tests (CI) and integration tests (stack), incl. the human-gate tests
specs/  evals/  docs/   # specs and milestone plans; eval cases and results; commands, write-up
```

### Fairer labels and more realistic faults (Milestone 15, development schedules only)

Three changes: each alarm now votes for the "true" fault an incident is graded against; SYNTHETIC congestion really exceeds a cell's capacity; and most sites send a SYNTHETIC "running on battery" alarm before they lose power.

| On 160 development schedules, new faults | Required | Before | After | Met |
|---|---|---|---|---|
| Site-power incidents labeled wrong | ≤ 10% | 26.8% | **25.2%** | **no** |
| Link-cut incidents labeled wrong | rises ≤ 1 point | 13.7% | 14.2% | yes |
| Single faults, right root ranked #1 | falls ≤ 1 point | 90.9% | 92.9% | yes |
| Two-fault incidents, right root ranked #1 | falls ≤ 1 point | 70.5% | 72.4% | yes |

**The keep rule (at least 5 points fewer wrong site-power labels) was not met.** Versions that let the classifier use the battery alarm reached 15% to 16%, but called more link cuts power losses, which broke that limit. By the project owner's decision, an exception to the plan, the correlator keeps using the alarm to order roots that fit equally well, and the console tells the operator when to check for a power loss.

- **Not confirmed on unseen schedules:** nothing went to a judgment run, so these numbers are optimistic.
- **Congestion is still missed:** 15 of 1,109 faults detected, although every one now overloads its cells.
- **Not comparable with the sections above:** the faults changed.

Run: `58ff4ed1`. Details: `evals/results-log.md`.

## Known limits

- **Faults, topology, field reports and change events are SYNTHETIC; latency, load and drop rate are MODELED.** Only the traffic is real. Public telecom data with labeled faults is essentially unavailable; every synthetic part is labeled as such.
- **The same project injects the faults and detects them.** Time-based splits, a separate test seed, new fault locations and unseen report templates limit this circularity but don't remove it. Test fault magnitudes come from the training ranges (`DECISIONS.md` 2026-12-06).
- **Validation numbers are optimistic:** detectors, correlator settings and the classifier were all tuned on those weeks. Only the test numbers are unbiased, and they are measured on one 17-day window.
- **Congestion is mostly missed** (3/13 on test; 0/10 on the last hold-out; 15/1,109 on Milestone 15's more realistic faults; three methods tried, none of which caught it within the false-incident cap), and **false incidents exceed the budget on the holiday weeks** (1.59/day).
- **The classifier never labels "no fault"** as tuned, so every false incident is mislabeled; on real faults it beats the signature baseline on test, but not overall on Milestone 12's hold-out (12/43 against 11/43 mislabels).
- **An incident with two faults can still point at the wrong root.** Splitting (Milestone 13) raised the right root from 27.3% to 67.3% of such faults, so about a third are still wrong; for config pushes the right root comes first in 225 of 395. Splitting also raised wrong labels on backhaul incidents; after Milestone 14's rule 12.2% are still wrong, over the 10% bar.
- **The ops agent does not answer better than the pipeline it reads.** On 49 validation questions about root, team and false alarms, reading the stored incident out gets 37 right and the agent 36 (26 incidents, too few to call either better). Its written explanation and citations are not graded.
- **Nothing tells the operator reliably when the pipeline is wrong.** On 160 practice schedules (SYNTHETIC faults) 21.9% of incidents have a wrong root or label. Four fixed rules were tested as a "check this first" warning against limits set in advance, and none met them all; the nearest missed by 0.6 points. So none was added. The console's existing warnings appear on about a third of incidents, and 55% of those are right. The agent is no better a warning: on the 26 recorded incidents it held back on exactly the 6 where no fault signature matched, which a one-line rule does too.
- **An incident is most often wrong when it first appears.** At live pace (simulated clock, the same 160 practice schedules) 28.6% have a wrong root or label at first, 22.3% after 30 minutes, then the rate levels off. The nearest rule was tested again there against the console's existing warnings (Milestone 20): it is right more often with fewer marks, but at 60 minutes only 51.7% [49.8%, 53.6%] of its marks are on wrong incidents, and the limit, set in advance, was 50% at the interval's low end. It was not added.
- **A new incident can still change, and no time was confirmed after which it is settled.** On the same schedules 13.8% of incidents end with another root or fault category than they first showed, or are merged into another (Milestone 21; one that changes and changes back is not counted). A note naming the first 30 minutes was tested against limits set in advance: 5.8% [5.2%, 6.4%] still end differently from what they say at that point, and the limit was 5%, so it was not added. Looking again helps with real faults (8.3% go from wrong to right, 2.2% the other way), not with false incidents (97.5% stay wrong). The console says only that an incident is still open to change.
- **Live speed is tested mostly on a simulated clock.** One day also ran through the real pipeline at a live pace (about 4 hours, 4 incidents opened): the end equaled offline and an approved incident never changed. Acting on an incident that is still growing freezes it, so the rest of its fault opens a second one (on 25 development schedules, 55% of incidents approved an hour after they appeared), which names the first, and the console shows the link on both. Other incidents keep their alarms and roots (0 of 1,448 changed, on 50 development schedules). If the detector stalls for more than a minute behind stored telemetry (seen once, when the computer slept during a replay), an incident can be closed too early and its later alarms open another. An incident appears at its first alarm and updates until it is final; on 25 development schedules (1,354 incidents) the final incidents equal the offline ones, but the first version shown ranks the root first for 80.9% of single faults, against 91.5% once final. All final-test numbers come from fast replays.
- **"True" labels are a judgment when faults overlap.** Up to Milestone 14, an incident matching several injected faults was graded against the one sharing the most cells, and a tie went to the lower fault ID. Since Milestone 15 each alarm votes for the fault on its cell at that time. The numbers above use the earlier rule; on 160 development schedules the overall wrong-label rate is 20.9% under both.
- **The meshed topology (Milestones 10-15) is measured on validation weeks only;** its own test numbers would need a fresh test window. The dying-gasp and battery-alarm rates are assumptions from domain knowledge, not measured from any network.
- **A site whose outage began before the evidence window is judged silent** (no dying gasp seen), so its uplinks rank first. Left as it was: fixing it changes ranking after the hold-out judgment, so a fix would need a fresh schedule and its own judgment.
- **Power loss and a cut uplink can look the same** in the traffic. About one site-power incident in four is still labeled wrong (25.2%, development schedules).
- **Small scale:** 144 grid squares, one aggregation layer, 73 test faults, and 6 test incidents for the agent (25 questions). The confidence intervals are wide.
- **The data is from 2013–2014** and covers voice, SMS and internet activity, not modern 5G RAN counters.
- **Kubernetes is a one-node local cluster.** It shows replicas, load balancing and queue-based autoscaling, not failover across machines; the data services stay in Compose.
- **No real alarm feed, OSS or ticketing integration.** In a real engagement, the agent's tools would wrap the customer's APIs.
- **Agent:** one model was measured (`gpt-6-luna`). The agent's answers are drafts; a human decides.

## Licenses

- **Code:** MIT ([`LICENSE`](LICENSE)). The license covers the code and docs only; the Milan data stays under ODbL 1.0 and is never redistributed here.
- **Data:** Telecom Italia Big Data Challenge, Milan, **ODbL 1.0**: used "[from BigDataChallenge contest](http://www.telecomitalia.com/tit/en/bigdatachallenge.html)" ([ODI node Trento](http://theodi.fbk.eu/)). Raw data and derived databases are not redistributed.
- **Main dependencies** (versions pinned in `uv.lock`):

| Dependency | License |
|---|---|
| confluent-kafka, openai, mlflow-skinny, pyarrow, xgboost, streamlit, pyspark | Apache-2.0 |
| pandas, scikit-learn | BSD-3-Clause |
| polars, optuna, pydantic, PyYAML | MIT |
| psycopg | LGPL-3.0 (used as a library, unmodified) |
| Container images: PostgreSQL, Apache Kafka, MLflow, Grafana | PostgreSQL License, Apache-2.0, Apache-2.0, AGPL-3.0 (run unmodified) |

## Later

- Detect congestion from load against capacity, and retune the "no fault" label (both need a new validation round before any new test numbers).
- A production cluster: several nodes, managed Postgres and Kafka, and an ingress with TLS in front of the console.
- A live public data feed as a display-only Kafka topic.
