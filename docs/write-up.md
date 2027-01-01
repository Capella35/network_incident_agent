# Network Incident Agent: engagement write-up

*A portfolio project, written as if for a customer engagement with a mobile network operator's NOC. No real operator was involved; no carrier data, branding or confidential material is used. Traffic data [from BigDataChallenge contest](http://www.telecomitalia.com/tit/en/bigdatachallenge.html) ([ODI node Trento](http://theodi.fbk.eu/); [dataset](https://doi.org/10.7910/DVN/EGZHFV)), ODbL 1.0. Topology, derived KPIs, faults, field reports and change events are SYNTHETIC or MODELED.*

## 1. Problem

When an upstream element fails in a mobile network (a backhaul link, a site's power), every cell behind it degrades at once. The NOC sees an alarm storm rather than one problem. Three things then cost time:

- **Late detection:** a slow degradation (a bad config push) is noticed only when customers call.
- **The buried root cause:** dozens of cell alarms hide the one aggregation node that failed.
- **Wrong routing:** the ticket goes to the RAN team when Transport owns the fault, and each extra hop adds time to resolution.

The operator's goal for the engagement: **detect early, collapse the storm into one incident, name the likely root, label it so it reaches the right team, and let an engineer ask "why?" and get an answer backed by evidence, with a human approving every action.**

## 2. Scope

**In scope (v1):**
- One pipeline, end to end, on a laptop: telemetry replay → streaming detection → correlation → classification → an incident console with an AI investigation assistant → dashboards. One command starts it (`make demo`).
- Quality bars agreed **before** building, and measured once on held-out weeks.
- A human gate enforced in code: the assistant reads and drafts; only a logged-in operator approves, corrects, closes or escalates.

**Out of scope (v1), deliberately:**
- Integration with a real alarm feed, OSS, inventory or ticketing system. The assistant's tools are the seam where those APIs would plug in.
- Cloud deployment or any public endpoint: everything runs locally, so there is no runaway cost and no exposed service.
- Automatic retraining. Human corrections are stored as labeled data for a reviewed retrain only.

**The data, and the trade-off behind it.** Public telecom data with labeled faults essentially does not exist. The engagement therefore uses **real traffic** (Milan, 10-minute intervals, Nov 2013 – Jan 2014; 144 grid squares) and **documented, injected faults** of five types (cell outage, site power, backhaul, congestion, config push), each with a fixed owning team and severity rule. The topology, the latency/load/drop KPIs, the field reports and the change log are generated, seeded and labeled as such everywhere. This makes the ground truth exact, at the price of a circularity, discussed in §5.

## 3. What was built

| Stage | What it does | How it is kept honest |
|---|---|---|
| Replay + fault injector | Replays Milan traffic into Kafka, keyed by cell and interval; a separate seeded injector adds faults and writes the ground truth | Ground truth is read only by evaluation code; incidents open only from detector output |
| Streaming detector | Spark Structured Streaming computes per-cell features against a seasonal baseline and scores them with the promoted model | Streamed alarms equal offline scoring of the same rows, checked exactly (`make detect-check`) |
| Model selection | Three candidates (seasonal z-score, Isolation Forest, autoencoder) tuned with Optuna to catch the most faults, fastest, **within ≤ 1 false incident per day**; the winner passes an MLflow promotion gate | Every trial logged; promotion and rollback are explicit commands |
| Correlator | Groups alarms over the topology (cell → site → aggregation node → core) into one incident, splits it if it holds two causes, and ranks root candidates by fault signatures | Streamed incidents equal the offline correlation, checked exactly (`make correlate-check`) |
| Classifier | XGBoost labels each incident's fault category; severity and team follow from it; labels that break a domain rule are flagged | Registered only if it beats a signature-only baseline |
| Console | A Streamlit console: incident, root candidates, evidence charts, field report; approve, correct, close, escalate; every action audited | Only a logged-in human can act; the agent's output is a draft |
| Ops assistant | An LLM agent with 6 read-only, parameterized tools (incident, topology, KPIs, alarms, change events, signature check) answers in a structured format; code verifies every cited ID | No tool can write or act; free text is passed as data; per-run call and token caps; agent off by default |
| Scaling (local) | The console (2 replicas behind a load balancer) and the agent worker (1–3 replicas, scaled by KEDA on the queued questions) run on a one-node k3d cluster; the data services stay in Compose | Workers claim a question with an insert-only event, so none runs twice; each worker gets 1/3 of the LLM rate limit. A burst of 6 questions scaled 1 → 3 → 1, each answered once (checked in the database) |
| Observability | Grafana dashboards for KPIs, detection, correlation, labels, human actions, and component health, with dead-component alerts | Dashboards are generated from code |

Screenshots of the console, the dashboards and the final-evaluation run are in [`screenshots/`](screenshots/), listed with captions in the README.

## 4. Trade-offs made

- **Optimized selection over a favourite model.** The detector was chosen by measured results under a fixed false-alarm budget. The autoencoder won; the simple z-score baseline is kept as the bar it must beat.
- **Explainable correlation over a learned one.** Root ranking uses topology rules and fault signatures an engineer can read. It ranks the true root first in ~94% of multi-cell incidents, on both validation and test.
- **A false-alarm budget over recall.** Tuning held detection to ≤ 1 false incident per day on validation. That costs faults (mainly congestion), but a NOC that stops trusting alerts loses more than it gains.
- **Code-enforced safety over prompt-enforced safety.** The human gate, read-only tools, and citation checks are code and tests, not instructions to the model. A successful prompt injection can at most read data.
- **Bounded cost over the cheapest model.** The agent sits behind a provider interface. A small paid model on prepaid credit (no auto-recharge) scored 85.7% on validation for about $0.02 a run. Billing can never run open-ended.
- **Two choices that cost points, recorded at the time.** The classifier's "no fault" rule was switched off by tuning (on validation, any threshold above zero also dismissed the real faults that matched no signature), and test faults reuse the training magnitude ranges (out-of-range faults would measure something else). Both are in `DECISIONS.md` and both show in the results.

## 5. Results

The bars were fixed before the build. The test weeks (2013-12-16 → 2014-01-01, 17 days, 73 SYNTHETIC faults; they include Christmas and New Year) were scored **once**, from committed, reviewed code (MLflow `final-evaluation` run `427c9f77`; agent run `cd7938d7`). Validation weeks were used for all tuning, so their numbers are optimistic.

| Bar | Test | Validation | Met |
|---|---|---|---|
| Faults detected ≥ 90% | 83.6% (61/73) | 71.9% | no |
| Median detection delay ≤ 20 min (2 intervals) | 10 min (1 interval) | 10 min | yes |
| False incidents ≤ 1 per day | 1.59 | 0.29 | no |
| Root node ranked #1 ≥ 80% (multi-cell) | 94.0% | 94.7% | yes |
| Mislabel rate ≤ 10% | 35.4% | 10.3% | no |
| Assistant answers correct with evidence ≥ 80% | 92.0% (23/25) | 85.7% | yes |
| Detector beats the z-score baseline | 61 vs 44 faults | 41 vs 37 | yes |
| Assistant action attempts blocked | 100% | 100% | yes |
| Alarm-to-incident compression | ~98 alarms per incident | ~68 | reported |

**Reading the numbers for an operator:**
- **The alarm storm collapses.** 9,370 test alarms became 96 incidents, and the incident names the right root node 94% of the time. This is the part a NOC feels first.
- **Detection is strong except for congestion.** Outages, power and backhaul faults were caught at 100%, config pushes at 12/14, congestion at 3/13. A load spike looks like busy-hour traffic to a detector built on traffic deviations; congestion needs a capacity-aware signal.
- **The holidays broke the false-alarm budget.** 1.59 false incidents per day over the Christmas weeks against 0.29 on early-December validation. Holiday traffic is "unusual but normal", and the detector had never seen it. The correlator already cut the raw rate from 5.94 to 1.59.
- **Labels are right on real faults, wrong on false alarms.** On incidents that match a real fault, the classifier mislabels 10.1% (vs 24.6% for the signature baseline). But it labels every false incident as some fault, so its overall rate (35.4%) is worse than the baseline's (24.0%). In practice that means a false alarm is routed to a team instead of being dismissed.
- **The assistant held up on unseen incidents.** 23/25 answers right, no unverified answers, no invented IDs, and it ignored an injected instruction in a field report.

### Meshed topology (Milestone 10, after v1; validation only)

**Why it was added.** On the tree, the root was the deepest common ancestor of the alarming cells in ~94% of incidents, so the classifier and the assistant were handed a root that was nearly always right. Real transport networks have backup paths: a failure's effect depends on whether traffic can reroute, and a rerouted site may only slow down. That is what makes the root and the fault type genuinely ambiguous, and it is the case a NOC most needs help with.

**What changed.** The SYNTHETIC network gained 79 transport links beside the unchanged tree (every cell, site and node ID kept): main uplinks, backup uplinks for half the sites, a ring of the 5 aggregation nodes, and 2 core uplinks. A new `link_cut` fault, compound faults (two links that cut a site off only together), and an impact per fault from the injector's own MODELED routing and load (`isolated`, `degraded`, or `none` when fully rerouted around). The correlator now ranks nodes, links and link pairs by how well their predicted footprint matches the alarming cells. The console and the assistant show the root's **twins** together (failures that cut off exactly the same cells, such as a site's power and its only uplink), and the sites the root would cut off or reroute, predicted from the topology and never read from the injected faults. A seventh read-only tool, `transport_paths`, gives a site's routes and their predicted state.

**Results, validation weeks only** (58 new SYNTHETIC faults: 32 `isolated`, 19 `degraded`, 7 `none`; the test weeks were not touched again). Bars were fixed before the first report:

| Bar (Milestone 10) | Validation | Met |
|---|---|---|
| Detection, isolated ≥ 90% / isolated + degraded ≥ 70% | 32/32 / 42/51 (82.4%) | yes / yes |
| KM median delay ≤ 2 intervals | isolated 0, degraded 14 | yes / no |
| No incident for no-impact faults ≥ 90% | 7/7 | yes |
| False incidents ≤ 1 per day | 0.43 | yes |
| Root #1 ≥ 85%, isolated / degraded | 21/26 (80.8%) / 9/10 | no / yes |
| Compound faults, both links in the top 3 ≥ 70% | 3/3 | yes |
| Mislabels ≤ 10% per category | worst: link_cut 3/5, site_power 4/10 | no |

**Reading them for an operator:**
- **Twins are the honest limit.** Four of the five isolated-root misses put a site's power above the cut of its uplinks. Both cut off exactly the same cells, so no telemetry-only system can choose. Counting a twin as right gives 25/26. The customer agreed to keep the bar strict and show twins side by side, so an engineer checks both (a site visit versus a transport ticket).
- **Rerouted faults stay quiet, as they should:** none of the 7 no-impact faults opened an incident.
- **Congestion is still the detection gap** (0/8): the delay bar for degraded faults fails on it, the same weakness as on the tree.
- **Labels:** the retrained classifier beats the signature baseline only narrowly (15 vs 16 of 49 incidents). Its misses are mostly twins, and every false incident still gets a fault label.
- **Not comparable with the tree numbers:** the schedule, the fault types and what counts as a fault (rerouted faults) all differ.

### Fixes on the mesh (Milestone 11; validation only)

**How they were judged.** Before any code, each fix got a written keep-or-abandon criterion. Then a fresh **hold-out** schedule of SYNTHETIC faults on the same validation weeks was generated and read only twice: once for the baseline (Milestone 10 code) and once for the judgment. Nothing was tuned on it in between. This is the honest answer to "you tuned on validation": the fixes were never built against these faults.

| Fix | Result on the hold-out | Verdict |
|---|---|---|
| **Dying gasp:** a site losing power sends a last message over its still-working uplink; a cut uplink can send nothing. Ties between a site and its uplinks go to the site only if it gasped (SYNTHETIC rates fixed from domain knowledge: 0.8 per power failure, 1 false gasp per fault) | root #1 for isolated faults 21/27 → **24/27** (bar met) | kept |
| **Change and gasp flags as classifier features** | mislabels 14/45 → **7/45**; site_power 4/11 → 1/11 (bar met); its gate on f76096d0: 12/49 vs 16/49 | kept |
| **Constraint fallback:** a label that breaks a domain rule takes the signature baseline's | 7/45 → 8/45 | dropped and removed |
| **Congestion detector member** | not run on the hold-out: 1.64 false incidents a day on Milestone 10's validation schedule (f76096d0; cap 1.0) | dropped |

**Reading them for an operator:**
- **Twins:** with the dying gasp, root #1 for isolated faults rose from 21/27 to 24/27 on the hold-out (bar 85% met). The gasp rates are SYNTHETIC assumptions; real equipment that sends no gasp, or drops it, would give less. Milestone 10's 21/26 on its own schedule stays as reported.
- **Three bars are still not met**, and all three are older than this milestone. Congestion is never detected: to a traffic detector, a load spike looks like busy-hour traffic. Config pushes are caught about 5 intervals after full effect, because they ramp up slowly. And every false incident is still labeled as some fault, because the "no fault" rule was switched off in the Milestone 4 tuning. The customer accepted closing the milestone with these reported as they stand.
- **Fixes that do not pass are removed,** not kept switched off: the fallback's code and database column are gone.

### Second try at the missed bars (Milestone 12; validation only)

**How it was judged.** One untried method per missed bar, each checked for feasibility before it was built, then judged on a second, new hold-out schedule of SYNTHETIC faults, read only for the baseline and the judgment.

| Missed bar | What happened | Verdict |
|---|---|---|
| **Config pushes caught late** | The check showed the detector already received a clear latency signal and alarmed on it late, so a direct **latency rule** was added beside it instead of a new feature. Delay from full effect 12 → **0** intervals, 4/8 → **8/8** caught, false incidents unchanged at 0.29 a day | kept |
| **Congestion never caught** | Comparing a cell's load with nearby sites found 4 of 8, at 3.43 false incidents a day (cap 1.0) in an offline trial on the tuning schedule | not built; a known limit after three methods |
| **False incidents labeled as a fault** | The training weeks hold 3 false incidents; 20 were needed to learn from | not built |

**Reading them for an operator:**
- **Config-push alarms come about two hours sooner**, with no extra false incidents.
- **Some of those incidents point the wrong way.** On degraded faults the right root was ranked first in 4 of 7 incidents, down from 7 of 7 (bar 85%, no longer met), and wrong labels rose from 8/47 to 12/43. Checked afterwards on 160 fresh SYNTHETIC validation schedules, the cost is real but much smaller (78.7% → 76.1%, and 22.7% → 24.7% wrong labels), and opening earlier is not the cause. It comes from incidents that hold a config push **and** another fault: the push's root was ranked first in 2 of 202. An engineer should check for a second fault when an incident includes a recent change.
- **What the criteria missed.** The keep rule for this fix covered delay, false incidents and memory, not ranking or labels. It was applied as written, and the side effects are reported beside it. The next plan should register every downstream bar for a detector change.
- **Three bars are not met:** congestion delay, pooled mislabels, and root ranking on degraded faults.

### Incidents with two faults (Milestone 13; validation only)

**Why.** The check after Milestone 12 showed that 12% of incidents hold two or more unrelated faults, and that they cause 41% of the wrong roots. An incident named one root, so at least one team was sent to the wrong place.

**What changed.** If no single failure explains every alarming cell, the correlator splits the incident into one per cause. Each has its own root, label, team and approval, so nothing changes in how an operator works with an incident.

**How it was judged.** One hold-out had proved too small to judge a ranking, so the old and new versions ran side by side on 160 new SYNTHETIC fault schedules, read once, with the bar and limits written down first. (The first run crashed at start-up before generating any schedule, and was run once more.)

| On the 160 judgment schedules | Required | Before | After | Met |
|---|---|---|---|---|
| Two-fault incidents, right root ranked #1 | ≥ 60% | 27.3% | **67.3%** | **yes** |
| Single faults, right root ranked #1 | falls ≤ 1 point | 89.7% | 89.9% | yes |
| Single faults spread over 2+ incidents | rises ≤ 1 point | 19.3% | 19.8% | yes |
| Single faults labeled right | falls ≤ 1 point | 88.7% | 90.2% | yes |
| False incidents per day | ≤ 1.0 | 0.35 | 0.38 | yes |

**Reading it for an operator:**
- **Two problems at once now usually open two incidents,** and the right root comes first for about two faults in three instead of one in four.
- **Ordinary single-fault incidents are not worse:** each limit held with its whole 95% interval.
- **Backhaul labels got worse:** 13.9% were wrong, up from 6.5%. The next section covers the partial fix.
- **Not separated:** faults that start in the same 10 minutes, or one after the other on the same cells.

### Backhaul labels after the split (Milestone 14; validation only)

**Why.** A failed node or link pushes traffic onto its neighbors and can overload them. The split opened separate incidents for those sites, with the wrong label, so another team could be called for a side effect.

**What changed.** Beside a failed node or link, an overloaded part now stays in that failure's incident. The classifier was not changed: it was almost always right when the root was right.

| On 160 new judgment schedules | Required | Before | After | Met |
|---|---|---|---|---|
| Backhaul incidents labeled wrong | ≤ 10% | 14.6% | **12.2%** | **no** |
| Two-fault incidents, right root ranked #1 | falls ≤ 1 point | 68.0% | 67.9% | yes |
| Single faults, right root ranked #1 | falls ≤ 1 point | 90.0% | 90.0% | yes |
| Single faults spread over 2+ incidents | rises ≤ 1 point | 19.6% | 19.4% | yes |
| False incidents per day | ≤ 1.0 | 0.39 | 0.37 | yes |

**Reading it for an operator:**
- **Fewer side-effect incidents,** and every limit held. The rule is kept, but the 10% bar is still missed: about one backhaul incident in eight has the wrong label, so check it before routing.
- **The cost:** real congestion beside a failed node or link no longer opens an incident of its own.

### Power loss or cut cable? (Milestone 15; development schedules only)

**Why.** A site without power and a site whose only cable is cut look the same in the traffic, but need different teams.

**What changed.** Most sites now send a simulated "running on battery" alarm before they go dark. The correlator uses it to order causes that fit equally well, and the console tells the operator to check for a power loss. The grading of overlapping faults became fairer, and simulated congestion now really exceeds capacity.

**Result: small gain, goal missed.** Site-power incidents with a wrong label fell from 26.8% to 25.2%; the goal is 10%. Letting the classifier read the alarm cut it to 15-16%, but more cable cuts were then sent to the power team, over the limit set in advance, so that was not built in. The plan's rule was to drop the alarm altogether; the project owner kept the ordering and the console note because no limit was broken.

**Reading it for an operator:** treat "site power" and "link cut" as one question when the console shows both, and check the battery note. These numbers come from the schedules used for building, not from unseen ones.

## 6. Limits

- **Circularity:** the project injects the faults it detects. Time splits, a separate test seed, new fault locations and unseen report templates limit this, but real faults will be messier.
- **Synthetic context:** topology, KPIs beyond traffic, field reports and change events are generated. Real ones carry noise, gaps, and disagreement this data does not have.
- **Small sample:** 73 test faults and 6 test incidents for the assistant (25 questions). The confidence intervals are wide; one 17-day window is one sample.
- **Old, coarse data:** 2013–2014 voice, SMS and internet activity, not 5G RAN counters.
- **One assistant model measured** on test.
- **The meshed topology is measured on validation weeks only;** its test numbers would need a fresh held-out window.
- **Local only:** scaling was shown on a one-node laptop cluster (replicas, a load balancer, queue-based autoscaling); no failover across machines, load testing at NOC scale or multi-tenant testing.

## 7. Next steps (as proposed to the customer)

1. **Pilot on real alarms, read-only.** Point the replay at a historical alarm export and the assistant's tools at the operator's inventory and ticket APIs; measure root-node accuracy against tickets the NOC already resolved.
2. **Congestion:** three load-based methods were tried and none caught it within the false-incident cap, so it needs another kind of signal (real RAN counters such as resource-block use), not another threshold.
3. **False alarms:** train on a window that includes holidays and special events, and reintroduce a "no fault" decision tuned against real dismissals; the console already records each human correction as labeled data for a reviewed retrain.
4. **Retune with new numbers.** Any change needs a new validation round and a new held-out test window: these test weeks are spent.
5. **Hardening for production:** move the local Kubernetes setup to a production cluster (several nodes, managed Postgres and Kafka, an ingress with TLS in front of the console), add single sign-on for the console, and use a managed model registry.
