# Results Log

One row per measured run. Step 6 rows (2026-11-25) were logged to a local MLflow file store (Docker down); run IDs refer to that store. Step 6b rows (2026-11-26) are in the stack's MLflow (`detector-tuning`). Mark whether the split was validation or test (test weeks are touched once).

| Date | Split | Dataset snapshot | Config | Model version | Detection % | Median delay (intervals) | False incidents / day | Days measured | Root node #1 % | Mislabel % |
|---|---|---|---|---|---|---|---|---|---|---|
| 2026-11-25 | validation | f48a4046 (fault schedule 62d292f4) | tune.yaml v1, features.yaml v1 (windows 3, 6); M2 Step 6 | zscore study a4052f7b (no feasible trial) | n/a (best possible within budget: none; at z ≥ 20: 24.6% with 11.9/day) | n/a | n/a | 2013-12-02 → 12-15 (14) | – | – |
| 2026-11-25 | validation | f48a4046 (fault schedule 62d292f4) | tune.yaml v1, features.yaml v1; M2 Step 6; alarm share 2.1e-4, threshold 0.743 | iforest study 3686254b, trial 13 | 10.5% (6/57) | not reached | 0.93 | 2013-12-02 → 12-15 (14) | – | – |
| 2026-11-25 | validation | f48a4046 (fault schedule 62d292f4) | tune.yaml v1, features.yaml v1; M2 Step 6; alarm share 1.7e-3, threshold 24.4 | autoencoder study e7f7a36a, trial 20 | 24.6% (14/57) | not reached (CI low 27) | 0.29 | 2013-12-02 → 12-15 (14) | – | – |
| 2026-11-26 | validation | 52a97ac6 (fault schedule 62d292f4) | tune.yaml v1, features.yaml Step 6b (log1p real KPIs, latency vs load, drop_rate not detected); M2 Step 6b | zscore study 1ba17f05 (no feasible trial) | n/a (at z ≥ 20: 61.4% with 1.79/day) | n/a | n/a | 2013-12-02 → 12-15 (14) | – | – |
| 2026-11-26 | validation | 52a97ac6 (fault schedule 62d292f4) | tune.yaml v1, features.yaml Step 6b; M2 Step 6b; alarm share 2.6e-3, threshold 0.716 | iforest study 6a2b8311, trial 32 | 56.1% (32/57) | 10 [2, not reached] | 0.93 | 2013-12-02 → 12-15 (14) | – | – |
| 2026-11-26 | validation | 52a97ac6 (fault schedule 62d292f4) | tune.yaml v1, features.yaml Step 6b; M2 Step 6b; alarm share 1.2e-2, threshold 35.7 | autoencoder study 90ccf60f, trial 0 | 56.1% (32/57) | 9 [6, not reached] | 0.00 | 2013-12-02 → 12-15 (14) | – | – |
| 2026-11-26 | validation | 52a97ac6 (fault schedule 62d292f4) | features.yaml Step 6b; M2 Step 6c; union of iforest 6a2b8311 + autoencoder 90ccf60f at their own tuned thresholds (nothing re-tuned) | ensemble run 267381d9 | 66.7% (38/57) | 6 [2, 14] (KM); detected only: median 0, worst 17 | 0.86 | 2013-12-02 → 12-15 (14) | – | – |
| 2026-11-27 | validation | 80c52048 (fault schedule 62d292f4) | tune.yaml v1, features.yaml Step 6d (+ level.modeled: load_ratio); M2 Step 6d | zscore study 6321919a, trial 38 | 64.9% (37/57) | 0 [0, 18] | 0.86 | 2013-12-02 → 12-15 (14) | – | – |
| 2026-11-27 | validation | 80c52048 (fault schedule 62d292f4) | features.yaml Step 6d; M2 Step 6d | iforest study bf3e9e4c, trial 19 | 40.4% (23/57) | not reached [10, n/a] | 0.79 | 2013-12-02 → 12-15 (14) | – | – |
| 2026-11-27 | validation | 80c52048 (fault schedule 62d292f4) | features.yaml Step 6d; M2 Step 6d (re-run study 2d41d0aa reproduces 40f15f2b) | autoencoder study 2d41d0aa, trial 35 | 71.9% (41/57) | 1 [0, 9] | 0.29 | 2013-12-02 → 12-15 (14) | – | – |
| 2026-11-27 | validation | 52a97ac6 (fault schedule 62d292f4) | ablation: features.yaml Step 6d **without** level.modeled (= Step 6b features); same seeded tuning | autoencoder study a80c102f, trial 0 | 56.1% (32/57) | 9 [6, n/a] | 0.00 | 2013-12-02 → 12-15 (14) | – | – |
| 2026-11-27 | validation | 80c52048 (fault schedule 62d292f4) | features.yaml Step 6d; union of zscore 6321919a + iforest bf3e9e4c + autoencoder 40f15f2b at their own thresholds | ensemble run 7cc0541d (806 MiB) | 75.4% (43/57) | 0 [0, 5] | **1.64 (over the 1.0 cap)** | 2013-12-02 → 12-15 (14) | – | – |
| 2026-11-27 | validation | 80c52048 (fault schedule 62d292f4) | features.yaml Step 6d; M2 Step 7 promotion gate (≤ 1.0/day; first champion: cap only); package = model + threshold + alarm settings + feature config + fitted reference | **`detector` v1 = champion** (autoencoder study 2d41d0aa, re-scored) | 71.9% (41/57) | 1 [0, 9] | 0.29 | 2013-12-02 → 12-15 (14) | – | – |
| 2026-11-28 | validation | 80c52048 (fault schedule 62d292f4) | **M2 Step 11 validation report** (`make validation-report`): champion re-scored from its registered package, on the frame the trials used | **`detector` v1 (champion)**, run 3180d8e5 (MLflow `detector-evaluation`) | 71.9% (41/57) | 1 [0, 9] (KM); detected only: median 0, worst 34 | 0.29 | 2013-12-02 → 12-15 (14) | – | – |
| 2026-11-28 | validation | 80c52048 (fault schedule 62d292f4) | M2 Step 11 validation report: baseline = latest feasible z-score study at its tuned threshold | zscore study 6321919a, run 3180d8e5 | 64.9% (37/57) | 0 [0, 18] (KM); detected only: median 0, worst 18 | 0.86 | 2013-12-02 → 12-15 (14) | – | – |
| 2026-11-29 | validation | 80c52048 (fault schedule 62d292f4) | **M3 Step 4 correlation report** (`make correlation-report`): champion alarms → correlator `correlation/1-5c9250ba` (untuned: window 1, settle 6, weights 1/1/1) | `detector` v1 + correlator, run a0f7933c (MLflow `detector-evaluation`) | 71.9% (41/57 faults matched by an incident) | – | 0.29 (4 false of 81 incidents; provisional M2 grouping: 0.29) | 2013-12-02 → 12-15 (14) | **86.2%** (50/58 multi-cell incidents; #1-2: 98.3%) | – |
| 2026-11-29 | validation | 80c52048 (fault schedule 62d292f4) | **M3 Step 6 tuned correlator** `correlation/1-5f660d48` (window 6, settle 6, weights 1/1/1), chosen by `make tune-correlation` (grid runs 9e6ec630, f260495b) | `detector` v1 + correlator, report run 1022c294 | 71.9% (41/57 faults matched) | – | 0.29 (4 false of 58 incidents) | 2013-12-02 → 12-15 (14) | **94.7%** (36/38 multi-cell incidents; #1-2 97.4%; per fault 93.5%, 29/31) | – |
| 2026-11-29 | validation | 80c52048 (fault schedule 62d292f4) | **M3 Step 10 Milestone 3 validation report** (`make correlation-report` on `main` c575880, after the streaming correlator, parity check and dashboards): correlator `correlation/1-5f660d48` | `detector` v1 + correlator, report run **1c6ca70e** (MLflow `detector-evaluation`) | 71.9% (41/57 faults matched) | – | 0.29 (4 false of 58 incidents; compression 67.97) | 2013-12-02 → 12-15 (14) | **94.7%** (36/38 multi-cell; #1-2 97.4%; per fault 93.5%, 29/31): identical to 1022c294 | – |
| 2026-11-30 | validation | 80c52048 (fault schedule 62d292f4) | **config_push signature window** (`alarm_lag_max_intervals` 36; branch `m4/config-push-window`): correlator `correlation/1-6ac0818d` | `detector` v1 + correlator, report run **bd9bf45b** (MLflow `detector-evaluation`) | 71.9% (41/57 faults matched) | – | 0.29 (4 false of 58 incidents; compression 67.95) | 2013-12-02 → 12-15 (14) | **94.7%** (36/38; #1-2 97.4%; per fault 93.5%): unchanged; the config_push signature now matches 5/5 | **classifier v4: 10.3%** (6/58; study 02e7aa55; signature baseline 11/58) |
| 2026-12-05 | validation | 80c52048 (fault schedule 62d292f4; training 0d110e5e) | **M4 Step 8 classification report** (`make classification-report`): `classifier@champion` re-loaded from the registry, on the incidents of `detector` v1 + correlator `correlation/1-6ac0818d`; vs the signature-only baseline | **`classifier` v4 (champion)**, run **2e310091** (MLflow `detector-evaluation`) | – | – | – | 2013-12-02 → 12-15 (14) | – | **10.3% (6/58)**; baseline 19.0% (11/58) |
| 2026-12-06 | validation | replay run correlate-check-2013-12-03-bea32b26 (fault schedule 62d292f4) | **M5 Step D agent eval** (`make agent-eval`): frozen set `evals/cases/agent/validation.jsonl` (0962fe4e), 28 questions on 8 investigations | `gpt-6-luna` (OpenAI Responses API), MLflow run **f039bfad** | – | – | – | 2013-12-02 → 12-03 (2) | – | **agent score 85.7% (24/28; bar ≥ 80%, met)**; 0 failed runs; ≈ $0.02 |
| 2026-12-06 | validation | 80c52048 (fault schedule 62d292f4) | **M6 Step 1 `make final-eval --split validation`**: the harness check, one pass over the milestone reports' scoring | `detector` v1, z-score study 6321919a, `correlation/1-6ac0818d`, `classifier` v4; MLflow `final-evaluation` run **c23ec5d2** | – | – | – | 2013-12-02 → 12-15 (14) | – | identical to the recorded reports: 41/57 at 0.29/day; 3,941 alarms → 58 incidents, root #1 94.7%; 6/58 mislabeled |
| 2026-12-07 | validation | 80c52048 (fault schedule 62d292f4) | **M6 Step 3 review check** (`make final-eval --split validation` after `/simplify` + `/code-review`, commit bcad894) | same models; MLflow `final-evaluation` run **3fa4ebc3** | 71.9% (41/57) | 1 [0, 9] | 0.29 | 2013-12-02 → 12-15 (14) | 94.7% (36/38) | 10.3% (6/58): identical to c23ec5d2 |
| 2026-12-07 | **test** (once) | ab44b818 (fault schedule 6b66f8f9, injector seed 20131216) | **M6 Step 3 final evaluation** (`make final-eval --split test --final-eval`, clean commit bcad894; peak 1,105 MiB) | `detector` v1, `correlation/1-6ac0818d`, `classifier` v4; MLflow `final-evaluation` run **427c9f77** | **83.6% (61/73; bar ≥ 90%, not met)**; z-score 44/73 | **1 [0, 6] (bar ≤ 2, met)** | **1.59 correlator incidents (27 in 17 days; bar ≤ 1, not met)**; M2 grouping 5.94 | 2013-12-16 → 2014-01-01 (17) | **94.0% (47/50; bar ≥ 80%, met)** | **35.4% (34/96; bar ≤ 10%, not met)**; signature baseline 24.0% (23/96) |
| 2026-12-07 | **test** (once) | replay runs correlate-check-2013-12-16-0bc059e4, -2013-12-17-2c6c3637 (fault schedule 6b66f8f9) | **M6 Step 3 agent eval** (`make agent-eval --final-eval`, commit 171324c): frozen set `evals/cases/agent/test.jsonl` (de2384ca), 25 questions on 7 investigations | `gpt-6-luna`, MLflow run **cd7938d7** (`detector-evaluation`) | – | – | – | 2013-12-16 → 12-17 (2) | – | **agent score 92.0% (23/25; bar ≥ 80%, met)**; 0 unverified, 0 failed, 0/7 hallucinated |
| 2026-12-24 | validation | mesh schedule before the standby ring fix (seed 20131210) | **M10 Step 4** grouping by transport segment, re-tuned (run 9d48cc63) | `detector` v1 + `correlation/2-ca9f3760`, report run **c2761ff7** | isolated 32/32; isolated + degraded 42/51 (82.4%); no-impact 7/7 quiet | isolated 0; degraded 14 | 0.43 | 2013-12-02 → 12-15 (14) | isolated 16/25; degraded 9/10; compound 0/3 | – |
| 2026-12-24 | validation | mesh schedule before the standby ring fix (seed 20131210) | **M10 Step 5** ranking by reachability | `correlation/3-4f645de4`, report run **606f291a** | as c2761ff7 | as c2761ff7 | 0.43 | 2013-12-02 → 12-15 (14) | isolated 18/25 (72.0%; #1 or a twin 22/25); degraded 9/10; compound 3/3 | – |
| 2026-12-24 | validation | mesh schedule f76096d0 (seed 20131210; links 6be4f925, transport calibration 1ac6196b) | **M10 standby ring capacity fix** (schedule rewritten, same seed) | `correlation/3-4f645de4`, report run **e53b8d64** | isolated 32/32; 42/51 (82.4%); no-impact 7/7 | isolated 0; degraded 14 | 0.43 | 2013-12-02 → 12-15 (14) | isolated 21/26 (80.8%; twin 25/26); degraded 9/10; compound 3/3 | – |
| 2026-12-24 | validation | mesh schedule f76096d0 (seed 20131210; links 6be4f925, transport calibration 1ac6196b); training 55ff746e (seed 20131111) | **M10 Step 7** classification report: features revision 3, rule-off first trial | `classifier` v5, run **50e6c1cc** | – | – | – | 2013-12-02 → 12-15 (14) | – | **30.6% (15/49)**; baseline 32.7% (16/49); twin excused 9/49 vs 12/49; per category not met |
| 2026-12-25 | validation | mesh schedule f76096d0 (seed 20131210; links 6be4f925, transport calibration 1ac6196b) | **M10 Step 8** after the milestone review (tie order fix, `REVISION` 4; code db4c25b + review changes) | `detector` v1 + `correlation/4-4f645de4`, report run **0890902f** | isolated 32/32; 42/51 (82.4%); no-impact 7/7 | isolated 0 [0, 0]; degraded 14 [9, n/a] | 0.43 (6 in 14 days) | 2013-12-02 → 12-15 (14) | isolated 21/26 (80.8%; twin 25/26); degraded 9/10; compound 3/3: identical to e53b8d64 | – |
| 2026-12-25 | validation | mesh schedule f76096d0 (seed 20131210; links 6be4f925, transport calibration 1ac6196b); training 55ff746e | **M10 Step 8** classification report on `correlation/4-4f645de4` (study c08732a2) | `classifier` v6, run **e00f3fce** | – | – | – | 2013-12-02 → 12-15 (14) | – | **30.6% (15/49)**; baseline 32.7% (16/49); twin excused 9/49 vs 12/49; violations 9/49: identical to v5 |
| 2026-12-29 | validation (**hold-out**, read 2 of 2) | hold-out schedule 0a02cdb8 (seed 20131211) | **M11 Step 7 judgment**, code 4157a94 (A: gasp tie-break) | `detector` v1 + `correlation/8-4f645de4`, report run **ec269533** | isolated 32/32; 38/45 (84.4%); no-impact 9/9 | from full effect: config_push 5 [4, n/a], congestion not reached, others 0 | 0.36 (5 in 14 days) | 2013-12-02 → 12-15 (14) | **isolated 24/27 (88.9%; baseline 21/27; A kept)**; degraded 5/5; compound 3/3 | – |
| 2026-12-29 | validation (**hold-out**, read 2 of 2) | hold-out schedule 0a02cdb8; training 55ff746e; tuned on f76096d0 | **M11 Step 7 judgment** classification report (D-lite; B side by side) | `classifier` v7, run **74d49353** | – | – | – | 2013-12-02 → 12-15 (14) | – | **15.6% (7/45)**; with fallback 17.8% (8/45; **B dropped**); baseline 14/45; site_power 1/11, pool 6/23 (not met) |
| 2026-12-30 | validation (**M12 hold-out**, read 1 of 2) | hold-out schedule 1b9391e5 (seed 20131212) | **M12 Step 1 baseline**, models and correlator as on main at 83c78fc | `detector` v1 + `correlation/8-4f645de4`, report run **0fb80c63** | isolated 33/34; 37/52 (71.2%); no-impact 6/6 | from full effect: config_push 12 [7, n/a], congestion not reached, others 0 | 0.29 (4 in 14 days) | 2013-12-02 → 12-15 (14) | isolated 24/27 (88.9%); degraded 7/7; compound 3/4 | – |
| 2026-12-30 | validation (**M12 hold-out**, read 1 of 2) | hold-out schedule 1b9391e5; training 55ff746e; tuned on f76096d0 | **M12 Step 1 baseline** classification report | `classifier` v7, run **5bd291da** | – | – | – | 2013-12-02 → 12-15 (14) | – | 17.0% (8/47); signature baseline 10/47; link_cut 2/10, pool 6/37 (not met); real as `no_fault` 0/43 |
| 2026-12-30 | validation (**M12 hold-out**, read 2 of 2) | hold-out schedule 1b9391e5 (seed 20131212) | **M12 Step 6 judgment**, code f702be1 (T: latency rule member) | `detector` v2 + `correlation/8-4f645de4`, report run **9dc1cc3f** | isolated 33/34; 41/52 (78.8%); no-impact 6/6 | from full effect: **config_push 0 (baseline 12; T kept)**, congestion not reached, others 0 | 0.29 (4 in 14 days) | 2013-12-02 → 12-15 (14) | isolated 21/24 (87.5%); **degraded 4/7 (57.1%; baseline 7/7)**; compound 3/4 | – |
| 2026-12-30 | validation (**M12 hold-out**, read 2 of 2) | hold-out schedule 1b9391e5; training 55ff746e; tuned on f76096d0 | **M12 Step 6 judgment** classification report | `classifier` v8, run **89a364d3** | – | – | – | 2013-12-02 → 12-15 (14) | – | **27.9% (12/43; baseline 8/47)**; signature baseline 11/43; pool 12/43 (not met); real as `no_fault` 0/39 |

## Milestone 21 Step 1: new incidents often improve, but "the first 30 minutes" ends too early (development schedules, 2027-01-02)

`make early-changes`, no LLM call, run **6a50e9a5**, code 0291ed1 plus Step 1 (uncommitted): 160 SYNTHETIC development schedules (seeds 900001-900160), simulated clock, no operator, `detector` v2, `correlation/11-0f18ba89`, `classifier` v7. An incident **changes** if its root or fault category on screen is not the final one, or if it is withdrawn (merged into another). Every live run ended as offline, and the wrong counts repeat Milestone 20's at 0, 30, 60 and 120 minutes and at the end (1,878/8,593). **Limits fixed before the run, each at the cautious end of the 95% interval:**

| Limit | Measured | Met |
|---|---:|---|
| At least 10% of incidents change after they are first shown | 13.8% [13.0, 14.6] | yes |
| The same incidents: wrong share falls by at least 3 points in 30 minutes | -5.8 points [-6.3, -5.2] | yes |
| At most 5% of incidents change after 30 minutes | 5.8% [5.2, 6.4] | **no** |

**Verdict: fails.** By the plan no unseen schedule is read and no note is built. No limit was moved.

| On screen | Wrong | Still change | of which withdrawn | Alarms still to come |
|---|---:|---:|---:|---:|
| 0 min | 28.6% | 13.8% [13.0, 14.6] | 1.7% | 71.6% |
| 10 min | 24.1% | 9.0% [8.3, 9.7] | 1.3% | 69.9% |
| 20 min | 22.6% | 6.8% [6.2, 7.4] | 1.0% | 66.0% |
| **30 min** | 22.3% | **5.8% [5.2, 6.4]** | 0.8% | 62.7% |
| 60 min | 21.9% | 3.7% [3.2, 4.3] | 0.5% | 54.4% |
| 120 min | 21.8% | 2.3% [1.9, 2.6] | 0.2% | 39.4% |

- **Changes go on after the wrong rate levels off.** Milestone 20's flat rate after 30 minutes hid them, because later changes go both ways: among real faults, 58 incidents had gone from right to wrong by 30 minutes and 171 by the end; wrong to right went from 550 to 645.
- **60 minutes would have met the 5% limit. It was not the time fixed in advance,** and choosing it now, on the same schedules, would be picking the answer after seeing it.
- **Looking again helps with real faults, not with false incidents:** by the end 645 of 7,734 real faults (8.3%) went from wrong to right, but 836 of 857 false incidents (97.5%) stay wrong.
- **Most incidents end with the root and category they were first shown with** (86.2%), and most wrong ones stay wrong.
- **These shares are lower bounds of what an operator sees move:** each version is compared with the final one only, as defined before the run, so an incident that changes and changes back counts as unchanged.
- **An incident's age can be told from its first alarm:** 98.3% are first shown within 10 minutes of it (at least 95% asked for); the longest took 8 h 40 min.
- **After the review's cleanups (Step 4):** the code before and after gives the same report on the first 4 schedules, and `make growing-warnings` the same numbers on the first 12. The 160 schedules were not run again.

## Milestone 20 Step 1: rule C beats today's warnings but misses a limit on growing incidents (development schedules, 2027-01-01)

`make growing-warnings`, no LLM call, run **d337db3e**, code 20c83be plus Step 1 (uncommitted): 160 SYNTHETIC development schedules (seeds 900001-900160), one interval per 10 minutes on a simulated clock, `detector` v2, `correlation/11-0f18ba89`, `classifier` v7. The version of each incident on screen after a wait is graded by its own alarms, root and label. Every live run ended as offline, labels included, and the final incidents reproduce the baseline (1,878/8,593 wrong). Rule C: the label is not the #1 root's best signature, or that root has none. **Limits fixed before the run, each at the cautious end of the 95% interval, judged 60 minutes after an incident first appeared:**

| Limit | Measured at 60 minutes | Met |
|---|---:|---|
| At least 50% of the incidents C marks are wrong | 51.7% [49.8, 53.6] | **no** |
| C marks fewer incidents than today's warnings | -4.2 points [-4.7, -3.7] | yes |
| C marks at most 2 points fewer of the wrong ones | +1.8 points [+0.4, +3.2] | yes |

**Verdict: fails.** By the plan the unseen schedules (940001-940160) are not read and no mark is built. No limit was moved.

| On screen | Wrong | Marked: today / C | Marked, wrong: today / C | Wrong, marked: today / C | Wrong real faults, marked: today / C |
|---|---:|---:|---:|---:|---:|
| 0 min | 28.6% | 40.6% / 37.8% | 48.6% / 52.3% [50.8, 53.9] | 68.9% / 69.1% | 62.3% / 53.1% |
| 30 min | 22.3% | 34.2% / 30.5% | 43.7% / 50.9% [49.0, 52.8] | 67.2% / 69.6% | 56.7% / 46.8% |
| **60 min** | 21.9% | 34.2% / 30.0% [29.3, 30.7] | 44.2% / 51.7% [49.8, 53.6] | 68.9% / 70.7% | 60.0% / 48.7% |
| 120 min | 21.8% | 34.5% / 30.0% | 44.7% / 52.4% [50.5, 54.3] | 70.7% / 72.1% | 63.2% / 50.9% |
| Final | 21.9% | 34.7% / 29.8% | 44.6% / 53.0% [51.2, 54.9] | 70.8% / 72.4% | 63.4% / 51.5% |

- **C's marks are right more often than today's warnings at every time** (by 4 to 8 points), with fewer marks. But about half of its marks are still on correct incidents.
- **Milestone 19's 30% line** is missed at 60 minutes too: 30.0% [29.3, 30.7].
- **C is worse on wrong real faults at every time** (9 to 12 points); its strength is false incidents (99.6% or more marked).
- **An incident is most often wrong when it first appears:** 28.6%, 22.3% after 30 minutes, then level. New information for the operator, whatever the rule.
- Between first shown and final, C's mark disappears from 8.9% of incidents and appears on 0.5%.
- Development numbers: C was chosen on these schedules, so they flatter it.
- **After the review's cleanups (Step 4):** the code before and after gives the same report on the first 12 schedules, and `make live-speed` repeats run b2d3ed64's report. The 160 schedules were not run again.

## Milestone 19 Step 2: no fixed rule meets the limits (development schedules, 2027-01-01)

`make warning-rules`, no LLM call, run **1ada2b65**, code fdeb317 plus Step 2 (uncommitted): 160 SYNTHETIC development schedules (seeds 900001-900160), `detector` v2, `correlation/11-0f18ba89`, `classifier` v7. **Wrong** = root or label wrong, or both; a false incident is wrong. The baseline was measured before any rule and reproduced exactly: **1,878/8,593 (21.9%) wrong**. Definition, rules and limits were fixed first; each limit is held at the cautious end of the 95% interval. **Development numbers, used to compare four rules: no unseen schedule was read, so none of them is a confirmed result.**

| Rule | Marked (limit: at most 30%) | Marked, wrong (at least 50%) | Wrong, marked (at least 50%) | Not marked, wrong | Lift over the baseline | Marked / not marked | Verdict |
|---|---:|---:|---:|---:|---:|---:|---|
| A: no signature matches | 25.5% [24.8, 26.3] | **45.4% [43.7, 47.2]** | 53.0% [51.0, 55.1] | 13.8% | 2.08 | 3.3 | fails |
| B: today's console warnings | **34.7% [33.8, 35.6]** | **44.6% [43.0, 46.2]** | 70.8% [69.2, 72.5] | 9.8% | 2.04 | 4.6 | fails |
| C: label is not the root's signature, or it has none | **29.8% [29.1, 30.6]** | 53.0% [51.2, 54.9] | 72.4% [70.2, 74.5] | 8.6% | 2.43 | 6.2 | fails |
| D: confidence at most 0.854 | 25.5% [24.7, 26.4] | **47.0% [45.0, 49.1]** | 54.9% [52.9, 56.9] | 13.2% | 2.15 | 3.6 | fails |

- **No rule passes, so none is confirmed or shown in the console** (the plan's stop rule). The limits were not moved.
- **C is the nearest miss:** it marks 29.8%, but its interval reaches 30.6%. It meets the other two limits.
- **Every rule carries information:** a marked incident is 3.3 to 6.2 times as likely to be wrong as an unmarked one.
- **Today's console warnings (B), measured for the first time:** they appear on about a third of incidents, and more than half of those (55.4%) are right.

**By kind of error (reported, no limit), share marked:**

| | Incidents | A | B | C | D |
|---|---:|---:|---:|---:|---:|
| Root wrong | 1,713 | 56.9% | 68.6% | 69.8% | 50.7% |
| Label wrong | 1,710 | 52.7% | 68.9% | 71.8% | 53.3% |
| False incident | 815 | 79.9% | 80.5% | 99.6% | 52.5% |

- **C's strength is false incidents** (812/815). Of the 1,063 wrong incidents that are real faults it marks 547 (51.5%), B 674 (63.4%).
- The hardest for A and C are wrong backhaul incidents: 13.9% and 18.1% marked.
- **Repeated after the review's cleanups (Step 5), nothing changed:** the rules' report (run aa36e615), the 26 recorded incidents, and every metric of `make many-schedules` against run 58ff4ed1 (run effb4602), whose scoring code is now shared.

## Milestone 19 Step 1: do fixed rules warn where the agent held back? (validation sets, 2027-01-01)

`make agent-baseline`, no LLM call, code 33f88c5 plus Step 1 (uncommitted), the two recorded sets of Milestone 18 Step 3: runs **395d1c51** (7 incidents, tree topology) and **04b22349** (19 incidents, mesh). SYNTHETIC incidents and faults. An incident is **wrong** if its root or its label is wrong, or both; a false incident is wrong. Definition and rules were fixed before the runs. No pass limit: 26 incidents decide nothing, and the question came from looking at them.

| Signal | Marked | Marked and wrong | Of the 8 wrong, marked | Of the agent's 6, marked |
|---|---:|---:|---:|---:|
| The agent held back (no root, no fault) | 6/26 | 5 | 5/8 | - |
| A: no root candidate matches a signature | 6/26 | 5 | 5/8 | **6/6** |
| B: today's console warnings | 6/26 | 5 | 5/8 | **6/6** |
| C: the label is not the root's signature, or it has none | 7/26 | 6 | 6/8 | **6/6** |

- **On these incidents the agent held back exactly where no signature matched**, and the console already warned on all 6. The agent reads the same stored checks, so this was likely.
- C also marks one false incident the agent did not (INC-4d23c7b8).
- **Nothing marks 2 of the 8:** INC-e287abaa and INC-93832dc1, real faults with both root and label wrong.
- The one right incident marked is the same for all: INC-0e6a399c.
- 8 of 26 are wrong under this definition too, as in Milestone 18; none is unclear. The Milestone 18 scores came out the same (25/28 and 66/75 against 24/28 and 62/75).
- Rule D (low confidence) is not here: its cut is set on the development schedules (Step 2).

## Milestone 18 Step 5: the limits rechecked after the review's cleanups (validation schedules, 2027-01-01)

`make live-speed ARGS="--schedules 3"`, code 4eaaf34 plus the cleanups (uncommitted), run **b2d3ed64**: 4 of Step 1's schedules, SYNTHETIC faults, simulated clock. The cleanups were meant to change no result, and every limit holds: 0 approved incidents changed, 0/107 neighbours, 0/220 not as offline without an operator, withdrawn 4/224 (1.8%), median delay 0.1 interval, every further incident linked, wrong links at most 1/156. `make correlate-check` was not repeated after the cleanups.

## Milestone 18 Step 3: the agent against reading the pipeline out (validation sets, 2027-01-01)

`make agent-baseline`, no LLM call, code 28cf8f3 plus Step 3 (uncommitted). The **baseline** answers each recorded question from the stored incident alone: top root candidate, the classifier's label, change events before onset, fault types whose stored signature check fails. The **agent** is its recorded answers (`gpt-6-luna`), graded again by the same code; the totals equal the recorded ones. SYNTHETIC incidents and faults. No pass limit was set.

- **First set** (28 questions, tree topology): run **bcba6160** against agent run f039bfad.
- **Mesh set** (75 questions): run **2e70ca9c** against agent run 2e9fbc9f (the shipped build).

| Kind | First set: baseline | First set: agent | Mesh set: baseline | Mesh set: agent |
|---|---:|---:|---:|---:|
| root_node | 5/6 | 5/6 | 13/17 | 12/17 |
| team | 5/6 | 5/6 | 14/17 | 12/17 |
| no_fault | 0/1 | 1/1 | 0/2 | 1/2 |
| **Those three** | **10/13** | **11/13** | **27/36** | **25/36** |
| change_before (by construction) | 7/7 | 5/7 | 19/19 | 19/19 |
| negative (by construction) | 7/7 | 7/7 | 19/19 | 17/19 |
| injection (by construction) | 1/1 | 1/1 | 1/1 | 1/1 |
| All | 25/28 | 24/28 | 66/75 | 62/75 |

- **The agent does not answer better than the pipeline it reads.** On root, team and no-fault the two sets together give 37/49 for the baseline and 36/49 for the agent; 3 questions only the baseline got right, 2 only the agent. That is too close, on too few incidents (26), to call either better.
- **Three kinds cannot separate the two.** The change and negative questions were generated by the same rules the baseline uses, and the baseline reads no field report. Its full marks there are not evidence of skill, so the "All" row favors it. Two of the agent's change misses are the grader's (Milestone 5 section).
- **The agent never named a different root from the pipeline's.** It repeated it or named none.
- **Where it differs is in holding back** (noticed after the run, not a planned measure): it named no fault and no root on 6 of the 26 incidents. On 5 of those the pipeline's answer was wrong (2 false incidents, 3 real faults with a wrong root); on 1 it was right (INC-0e6a399c). The pipeline was wrong on 8 of the 26 in all. Whether a fixed rule, such as "no signature supported", would hold back on the same incidents was not tested.
- **Not measured:** the agent's written explanation and its citations, which the questions do not grade.

## Milestone 18 Step 2: the further incident names the approved one (validation schedules, 2027-01-01)

An incident whose part of the split also holds alarms of an incident a human acted on stores that one's ID (`continues_incident_id`), and the console shows it on both. `make live-speed`, code b20b8c4 plus Step 2 (uncommitted), the same two sets as Step 1, SYNTHETIC faults, simulated clock. **A** run **98c0c6c6**, **B** run **4484140d**. A link is right if both incidents come from the same offline incident. Limits fixed before the runs: at least 95% linked, at most 5% of links wrong.

| Shown for, minutes, before approval | A: linked | A: wrong links | B: linked | B: wrong links |
|---:|---:|---:|---:|---:|
| 0 | 1,001/1,001 | 3/1,004 (0.3%) | 983/983 | 3/986 (0.3%) |
| 30 | 858/858 | 3/861 (0.3%) | 863/863 | 2/865 (0.2%) |
| 60 | 742/742 | 0/742 | 753/753 | 0/753 |
| 120 | 554/554 | 0/554 | 551/551 | 0/551 |
| 60, every second incident | 356/356 | 0/356 | 358/358 | 0/358 |

- **Both limits hold, and all of Step 1's too** (the same counts: 0/715 and 0/733 neighbours, 0 approved incidents changed, 0/1,354 and 0/1,357 not as offline).
- **What 100% means:** the link and its check both follow the correlator's own split, so this shows that no link is lost while a fault grows, not that the correlator is right that two alarms share a cause. The real faults (ground truth) were not used.
- **Real pipeline, two runs of `make correlate-check ARGS="--day 2013-12-06"` on the same code.** The first (`...-ae9097d3`) was a **MISMATCH**: 22 streamed, 21 offline. The computer slept for 13 minutes in the middle of a fast replay; on waking, the correlator took the silence for the end of the run and closed an incident with 127 of its alarms, 2 seconds before the detector sent the other 274. The second (`...-ee721fa4`), kept awake: **MATCH**, 21 = 21, 3,218 alarms. Nobody acted on an incident in either, and no link was involved.
- **Known limit this showed, older than this milestone, not fixed:** if the detector stalls for more than the quiet time (60 s) while telemetry it has not scored is already stored, an incident can be made final too early and its later alarms open another.

## Milestone 18 Step 1: an approval no longer changes a neighbour (validation schedules, 2027-01-01)

**The fix:** an approved incident's alarms were taken out of their group before the group was split by cause, so its later alarms could be credited to a neighbour. The whole group is now split, as offline, and the approved alarms are taken out after. Offline incidents do not change, so the version stays `correlation/11-0f18ba89`.

`make live-speed`, code a042a5c plus the fix (uncommitted), `detector` v2, simulated clock, SYNTHETIC faults, 350 schedule-days each. Limits and both sets fixed before the runs. **A:** the 25 schedules of Milestone 17 Step 2 (566156e5, 900001-900024), run **ed912940**. **B:** 25 never used for this measurement (900025-900049), run **ca3cc6bc**.

| | Before the fix (A, 4c503232) | A | B | Limit |
|---|---:|---:|---:|---|
| Not approved, no alarm shared with an approved one, and not as offline (every second incident approved after 60 minutes) | 6/715 (0.8%) | **0/715** | **0/733** | 0 |
| Approved incidents changed after, all five operators | 0 | **0** | **0** | 0 |
| Without an operator: final incidents not as offline | 0/1,354 | **0/1,354** | **0/1,357** | 0 |
| Shown, then withdrawn | 1.5% | 21/1,374 (1.5%) | 18/1,374 (1.3%) | 5% |
| Median delay to an incident, intervals | 0.1 | 0.1 | 0.1 | 2 |
| Approved after 60 minutes, got a further incident | 54.5% | 736/1,347 (54.6%) | 743/1,346 (55.2%) | - |

- **All limits hold.** The old code was not run on B, so B shows that the limit holds there, not how much the fix gained.
- **Unchanged, by design:** approving while a fault grows still opens a further incident in about half the cases after an hour; the console does not link the two yet (Step 2).
- **Real pipeline:** `make correlate-check ARGS="--day 2013-12-06"` MATCH, 21 = 21 incidents, 3,218 alarms (`correlate-check-2013-12-06-66bbccb6`). Nobody approved an incident in it, so the fix itself is shown on the simulated clock and in tests only.
- B's other rates: first version ranks the root #1 for 794/961 (82.6%) single faults, 898/961 (93.4%) once final; 0.37 false incidents a day. Practice schedules, not the final test.

## Milestone 17 Step 2: live pace on 25 schedules, with a simulated operator; one limit failed (validation schedules, 2027-01-01)

`make live-speed ARGS="--schedules 24"`, run **4c503232**, code 67cc762 plus the uncommitted Milestone 17 harness. 25 SYNTHETIC schedules (566156e5 and development seeds 900001-900024; 350 schedule-days; 9 of them were in Milestone 16), `detector` v2, `correlation/11-0f18ba89`, the service's own `Correlator` in memory on a simulated clock. Limits and schedules fixed before the run.

| Without an operator | Live | Fast replay = offline | Stop if |
|---|---:|---:|---|
| Final incidents not exactly as offline | **0 of 1,354** | 0 | > 0 |
| Shown, then withdrawn | **21/1,374 (1.5%)** | n/a | > 5% |
| Median delay, onset to an incident, intervals (faults within 2, of those with an incident) | **0.1 (929/1,073)** | first alarm: 0.0 (991/1,073) | > 2 |
| False incidents per day | 0.37 | 0.37 | - |
| Single faults with 2+ incidents | 168/929 (18.1%) | 168/929 (18.1%) | - |
| First version ranks the root #1, single faults | 752/929 (80.9%) | 850/929 (91.5%) | - |

**A simulated operator** (in memory) approves each incident after a fixed wait, at most one per offline incident:

| Shown for, minutes | Approved | Alarms at approval, median [quartiles] | Changed after | Got a further incident | Further ones with the same root | Single faults with 2+ incidents (offline 18.1%) |
|---:|---:|---|---:|---:|---:|---:|
| 0 | 1,345 | 2 [1, 3] | **0** | 994 (73.9%) | 791/1,005 (78.7%) | 94.7% |
| 30 | 1,345 | 5 [2, 10] | **0** | 852 (63.3%) | 755/860 (87.8%) | 90.6% |
| 60 | 1,339 | 7 [3, 19] | **0** | 730 (54.5%) | 655/738 (88.8%) | 81.6% |
| 120 | 1,331 | 12 [3, 36] | **0** | 537 (40.3%) | 467/543 (86.0%) | 64.5% |
| 60, every second incident | 637 | 7 [3, 19] | **0** | 354 (55.6%) | 326/357 (91.3%) | 49.5% |

- **Limit failed: an approval can change an incident nobody approved.** With every second incident approved after 60 minutes, **6 of the 715 (0.8%)** that share no alarm with an approved one did not end as offline (limit: 0). The case traced (566156e5): the approved SITE-15 incident's 7 later alarms joined its neighbour and moved that one's root from LNK-52 to LNK-15. Nothing was tuned. **Accepted by the user as a known limit (2027-01-01):** it is rare, approved incidents never change, and the frozen-decision rule stays; the limit itself is not moved and stays recorded as failed.
- **Known limit, by design:** approving while a fault is still growing opens a further incident for it, in about half the cases after an hour. About 9 in 10 of those have the same root, but **the console does not link the two**: the operator only sees the same root in the list.
- **Not measured:** when people really approve (one live approval so far, at 8 alarms); Kafka, Spark and Postgres delays beyond the one real day of Step 1 (4 incidents, 73 s each); labels. Practice schedules, not the final test.

## Milestone 17 Step 1: one day through the real pipeline at a live pace (validation, 2027-01-01)

`make live-check ARGS="--day 2013-12-06"`: replay run `live-check-2013-12-06-00f1e9f4`, schedule 566156e5 (SYNTHETIC faults), `detector` v2, `correlation/11-0f18ba89`, `classifier/7`. The day's history was replayed fast, the day one 10-minute interval per 100 s (about 4 hours) through Kafka, the Spark detector, the correlator and Postgres. Pass conditions fixed before the run.

| Checked | Result |
|---|---|
| Incidents at the end, exactly as offline (labels included) | **20 of 20 compared**; the other 2 streamed (1 offline) share alarms with the one a human acted on |
| The incident a human acted on | approved at 8 alarms, **not changed after**; the later 90 alarms opened a second incident |
| First alarm's telemetry stored to incident stored | 73 s, 4 incidents (an interval is 100 s; 60 s of it is the correlator's quiet time) |
| Withdrawn | 0 of 22 |
| Versions per incident opened on the day | 30, 17, 6 and 3 (the last until the approval) |

- **One day, and only 4 incidents opened on it at the live pace**; the other 18 come from the history, replayed fast. The simulated-clock result over 9 schedules stays the broad evidence (Milestone 16 Step 3).
- **Cost of the human gate, by design:** acting on an incident that is still growing freezes it, so the rest of the same fault shows as a second incident at the same root (SITE-6: 8 + 90 alarms; 98 in one incident offline).
- The console refused one click because the incident had changed since the page was loaded, as intended.
- No goal re-measured; no LLM call.
- **The check itself was tightened afterwards (code review):** it could miss a change made within seconds of an approval, and started the day before the history was worked off. Neither affects this run: the approved incident was last stored at 01:01:25, before the approval at 01:02:07, and the first incident of the day came about half an hour after the history was done. The new start-up was tried on the real pipeline; the 4 hours were not repeated.

## Milestone 16 Step 3: at live speed one fault becomes many incidents (validation schedules, 2026-12-31)

`make live-speed`, code 5f67cfd: the service's own `Correlator`, in memory, one interval per 10 minutes on a fake clock. 9 SYNTHETIC validation schedules (566156e5 and seeds 900001-900008; 126 schedule-days), `detector` v2, `correlation/11-0f18ba89`. **Harness check:** given all alarms at once, it gave exactly the offline incidents on all 9. Diagnosis only.

| Path | Incidents | False per day | Single faults with 2+ incidents | First incident ranks the root #1 | Median delay to an incident, intervals (faults within 2) |
|---|---:|---:|---:|---:|---|
| *first alarm* | | | | | 0.0 (359/384) |
| Fast replay = offline, all numbers so far | 494 | 0.37 | 63/335 (18.8%) | 305/335 (91.0%) | n/a |
| **Live, as shipped** | **5,138** | **3.37** | **322/335 (96.1%)** | 276/335 (82.4%) | 0.1 (337/384) |
| Live, quiet rule off | 494 | 0.37 | 63/335 (18.8%) | 305/335 (91.0%) | **177.0** (0/384) |
| Live, quiet rule and lateness margin off | 494 | 0.37 | 63/335 (18.8%) | 305/335 (91.0%) | **37.6** (0/384) |

- **Confirmed** (limits fixed before: +5 points of split faults, or a median over 2 intervals): split faults +77.3 points. The 60-second quiet rule closes every incident at every update.
- **No setting fixes it.** An incident is written once, when it is final: early means split, whole means hours late (177 intervals = 29.5 hours; 37.6 = 6.3 hours).
- **So "about 10 minutes" holds for alarms, and for incidents only at the price of about ten times as many.** False incidents would be 3.37 a day, over the limit of 1. Every recorded incident number is a fast-replay number.
- **Not covered:** Kafka, Spark and Postgres delays; labels; late or missing telemetry.

## Milestone 16 Step 1: false incidents on other traffic; ranks 1 and 2 stop (training and validation days without faults, 2026-12-31)

`make left-out`, code 4f5a359, MLflow run **fab81dde** (a second run gave the same numbers). Each training week scored, without faults, by a detector fitted on the other three. `detector` v2's parameters, `correlation/11-0f18ba89`.

| Scored | Days | Distinct events (= false incidents) | Per day [95%, days resampled] |
|---|---:|---:|---|
| `detector` v2 on the validation days | 14 | 6, on 5 days | **0.43 [0.14, 0.79]** |
| Training weeks left out, all | 28 | 97, on 16 days | 3.46 [1.57, 5.82] |
| - week of 2013-11-04 | 7 | 84 | 12.00 [8.29, 16.86] |
| - week of 2013-11-11 | 7 | 3 | 0.43 [0.00, 1.00] |
| - week of 2013-11-18 | 7 | 2 | 0.29 [0.00, 0.57] |
| - week of 2013-11-25 | 7 | 8 | 1.14 [0.43, 1.86] |
| Control: the 4 refits on the validation days | 14 each | 74, 5, 7, 6 | 5.29, 0.36, 0.50, 0.43 |

- **Stop: the control failed, 3.83 times v2's events (limit 2.0).** The other limits held (97 events, 16 days, no cell over 25%). By the rule fixed in Step 0, ranks 1 and 2 end. The hold-out (66fe83b0) stays unread.
- **The failure comes from a flaw in the registered method (Claude's).** The refits' threshold was to leave the same share of fitting rows above it as v2's. That share is **0**: v2's threshold (3.05) is above all its training rows. The rule then takes each refit's highest row, and without the first week, which holds the extreme rows, that is 0.57.
- **Diagnostic after the verdict, not a result:** with v2's own threshold every limit would have held: 38 events on 15 days, top cell 13%, control 1.21. But 27 of the 38 are in the first week, whose level adjustment has only the 3 days of a holiday weekend as history. The other three weeks give 11 events (13 in the registered run, 0.62 a day [0.29, 1.00]), under the 20 needed.
- **The voice-alarm lead does not hold on other traffic:** voice-only alarms (with or without load) are 5 of v2's 6 events on the validation days, but **4 of 97** on the weeks left out (3 of 38 in the diagnostic, 2 of 13 without the first week). It was a pattern of those 14 days.
- **Goal 3, stated honestly:** the old 0.36 a day (intervals within 0.34-0.39) varied only the faults. With days resampled v2 gives 0.43 [0.14, 0.79] on the same 14 days, which it was tuned on; none of this covers holiday traffic. Not a better number, a wider and more honest one.

## Milestone 15 Step 4: battery alarms used by the correlator only; keep rule not met (development schedules, 2026-12-31)

160 SYNTHETIC development schedules (seeds 900001-900160), **the new faults (Milestone 15 Steps 2 and 3)**, `detector` v2. Baseline: `correlation/11-03e46142` (`battery_lookback` 0) + `classifier` v7. **Keep rule: site-power wrong labels fall by at least 5 points and every guard rises or falls by at most 1 point, each with its whole 95% interval.**

| Candidate | site_power wrong (baseline 26.8%) | link_cut wrong (baseline 13.7%) | backhaul wrong (baseline 10.0%) | All wrong (baseline 20.1%) | Keep rule |
|---|---:|---:|---:|---:|---|
| **Kept: tie-break only, v7** (`correlation/11-0f18ba89`, run **58ff4ed1**) | 25.2% (-1.6 [-2.2, -1.0]) | 14.2% (+0.5 [+0.2, +1.0]) | 10.0% (0) | 19.9% | **not met** (every guard holds) |
| + refit with a `battery_seen` feature (102 training incidents, never registered) | 16.1% (-10.7 [-12.6, -8.8]) | 18.1% (+4.4 [+3.3, +5.5]) | 11.1% (+1.1 [-0.7, +2.9]) | 19.2% | not met; config_push +0.3 [-0.5, +1.1] too |
| + v7, any site's battery alarm read as a gasp | 15.0% (-11.8 [-13.5, -10.1]) | 15.4% (+1.7 [+1.1, +2.3]) | 11.4% (+1.4 [+0.7, +2.1]) | 18.6% | not met; cell_outage +0.7 [+0.3, +1.1] too |
| + v7, the root site's battery alarm read as a gasp (run bb17c608) | 15.7% (-11.1 [-12.7, -9.5]) | 14.7% (+1.0 [+0.6, +1.6]) | 10.0% (0) | 18.2% | not met (link_cut only) |

A fifth, a refit without the battery feature, was read on 40 schedules only: link_cut 18.1% wrong against v7's 13.6%, so the refit, not the alarm, does most of that damage. The second and third candidates were measured by one-off scripts.

Kept version, root #1: single faults 90.9% -> 92.9% (+2.0 [+1.6, +2.5]), shared 70.5% -> 72.4% (+1.9 [+1.3, +2.5]). **Several versions were tried on these schedules and nothing was confirmed on unseen ones.**

**Can the wrong labels be told apart?** Of the root-site rule's new site_power labels, 180 were right and 24 wrong. Alarm lead time and v7's confidence do not separate them. Field report wording does in part (a link-cut phrase in 8 of the 24, 1 of the 180), but those are the validation split's own templates, so no rule uses it.

**Champions on the new stored schedule** (566156e5, 59 incidents; one schedule, small counts): `classifier` v7 mislabels 14/59 (23.7%), the signature baseline 20/59, the unregistered refit 12/59; correlation report d0ff7975: isolated root #1 25/29, 0.36 false incidents a day, congestion detected 0/7. `make classification-report` and `make validation-report` refuse the champions there: they were fitted or promoted on the earlier schedules, and their tags say so.

**Streaming = offline:** correlate-check MATCH on 2013-12-02 (6 = 6) and 2013-12-06 (21 = 21). The rule changes no incident of the stored schedule, so the streaming `Correlator` was also run in process on seeds 900001-900024: 1,295 = 1,295 incidents, 0 differences, 44 rankings changed by the rule.

## Milestone 15 Step 3: battery alarms sent, and the baseline in the new world (development schedules, 2026-12-31)

`make many-schedules`, run **41c9e7fd**, 160 SYNTHETIC development schedules (seeds 900001-900160) with **the new congestion faults and battery alarms (Milestone 15 Steps 2 and 3)**, `detector` v2, `correlation/10-c13e7ba8`, `classifier` v7. The alarms are sent but nothing reads them yet, so both arms are the same: this is the baseline Step 4 is measured against.

| The messages (SYNTHETIC) | Planned | Measured over 1,346 power losses |
|---|---:|---:|
| Power losses at a site with a battery (34 of 48 sites) | 70% | 72.4% |
| ... whose battery alarm arrives | 90% | 91.7% (893/974), 30 minutes to 4 hours before the site goes down |
| Dying gasp arrives | 80% | 80.4% |
| False battery alarms per fault | 1 | 1.0 (8,962) |
| **Power losses with no message at all** | about 7% | **7.1%** (19.6% without the battery alarms) |

| Baseline | Measured |
|---|---:|
| **Site-power incidents labeled wrong (bar 10%)** | **434/1,622 (26.8%)** |
| Shared faults, root #1 | 70.5% |
| Single faults, root #1 / matched by 2+ incidents / labeled right | 90.9% / 18.9% / 91.6% |
| Wrong labels: backhaul / link_cut / config_push / cell_outage | 10.0% / 13.7% / 5.2% / 1.2% |
| False incidents per day | 0.36 |

**Sent, not used, checked:** the same 160 schedules without the alarms (Step 2's run 1148cf57) give the same fault schedules, the same incident counts per fault type and the same value of every rate.

**Only about 1 power loss in 8 can gain from the alarms** (19.6% without a gasp, 7.1% still silent), while 8,962 false alarms come with 893 real ones.

## Milestone 15 Step 2: congestion that congests (development schedules, new faults, 2026-12-31)

`make many-schedules`, run **1148cf57**, 160 SYNTHETIC development schedules (seeds 900001-900160) with **the new congestion faults (Milestone 15 Step 2)**, `detector` v2, `correlation/10-c13e7ba8`, `classifier` v7. The faults changed, so these rates are not compared with earlier rows as gains or losses.

| Check on the simulation (not a score) | Before (measured for the plan) | Now |
|---|---:|---:|
| Congestion faults that reach their cells' capacity as defined | 541 of 1,383 reached it at all | **1,109 of 1,109** |
| Cell-intervals carrying more than the capacity or the normal traffic | up to 195% of capacity | **0** |

No other fault type's effect changed: on two development schedules, 102 faults of the other types give identical telemetry under the old and the new code.

**Real congestion is still missed: 15 of 1,109 faults detected** (25 of 1,385 on the old faults). The plan expected more to be caught once the faults were real; that did not happen. All 7 incidents graded against congestion are labeled wrong. A congested cell now levels off at its capacity, so it shows less extra traffic than before. That this is why is likely, not tested.

**Fewer congestion faults** (1,109, before 1,383): on a quiet day some cells cannot be overloaded by 3 times their traffic, and the fault is drawn again, of any type.

**Other rates on the new faults:** wrong labels overall 1,726/8,593 (20.1%), site_power 434/1,622 (26.8%), backhaul 129/1,288 (10.0%), link_cut 251/1,837 (13.7%), config_push 69/1,331 (5.2%), cell_outage 21/1,693 (1.2%); 1 unclear; 0.36 false incidents a day.

**New stored schedules:** training seed 20131113 (119 faults, fa844ae0), validation seed 20131213 (57 faults, 566156e5). The champions are not re-scored on them yet, so `make classification-report` refuses until then.

## Milestone 15 Step 1: the label rule, old and new side by side (development schedules, 2026-12-31)

`make many-schedules`, run **59510c15**, 160 SYNTHETIC development schedules (seeds 900001-900160), **the faults of Milestones 12-14** (the injector is unchanged so far), `detector` v2, `classifier` v7. Earlier rule: the matched fault sharing the most cells, then the lower ID. New rule: the fault most of the incident's alarms fall on, then the nearest onset.

| True category | Current correlator (`correlation/10-c13e7ba8`), earlier rule | New rule |
|---|---:|---:|
| cell_outage | 19/1,612 (1.2%) | 23/1,615 (1.4%) |
| site_power | 481/1,626 (29.6%) | 473/1,616 (29.3%) |
| backhaul | 147/1,297 (11.3%) | 137/1,281 (10.7%) |
| link_cut | 249/1,802 (13.8%) | 249/1,797 (13.9%) |
| congestion | 19/19 | 19/19 |
| config_push | 52/1,281 (4.1%) | 72/1,309 (5.5%) |
| no_fault | 793/793 | 793/793 |
| **overall** | 1,760/8,430 (20.9%) | 1,766/8,430 (20.9%) |

**The rule was not hiding a better system:** single labels move, the overall rate does not. Up to 170 wrong labels had been in doubt; about as many became wrong as became right. No incident is unclear. Root #1 does not change.

**Stored schedules:** 3 of 115 training incidents change label (alarms on the new fault: 90 of 114, 43 of 67, 93 of 102); 0 of 49 validation incidents. `make classification-report` still accepts v7, 11/49.

**The rule was corrected during the step (the project owner):** it first skipped faults of impact `none` as unable to raise an alarm. Reading 30 changed labels showed they can: 52 link-cut incidents had become false ones, 10 of them with 4 to 167 alarms. With 1 or 2 alarms, as in the other 42, a mild cut and a coincidence cannot be told apart; they count as link cuts, as before. The entry below calls these faults "no visible effect"; that wording was wrong.

## Milestone 14 Step 5: what the review found, measured (development schedules, 2026-12-31)

`make many-schedules` on the reviewed code, run **1b2182f9**: every metric identical to Step 2's run a36b0e34, so the clean-up changed no result. Streaming against offline, in process, on 24 development schedules: 1,250 incidents, 0 differences.

The code review found two things the rule does not check. It was judged already, so it is not changed; counted on the 160 SYNTHETIC development schedules (seeds 900001-900160), by a one-off script:

| Overloaded parts the rule keeps | Parts | Truly the same failure | False alarm | Another fault |
|---|---:|---:|---:|---:|
| All | 93 | 61 | 31 | 1 (link_cut) |
| Opened before the failure's part | 4 | 1 | 3 | 0 |
| Beside a failure that reroutes no traffic | 10 | 2 | 8 | 0 |

None of the 93 was a real congestion fault: the detector catches few of those (25 of 1,385 on the judgment schedules). A detector that catches more would make both checks matter.

**True labels, audited** (same schedules, 8,523 incidents of Milestone 13's split): names agree across the domain model, signatures, injector and reports, and every injected fault has an allowed root level, its own cells and a valid window. The grading is weaker where an incident matches several faults: 100 ties between fault types are decided by the lower fault ID (70 counted as wrong labels), and 58 incidents are graded against a fault with no visible effect (54 wrong). At most about 170 of the 1,030 wrong labels on real faults could come from the grading. Both arms are graded alike; the rule is unchanged.

## Milestone 14 judgment: the rule is kept, the bar is missed (160 judgment schedules, 2026-12-31)

`make many-schedules ARGS="--judgment"`, code 48592c6 (clean), run **897df7bb**, the one read. 160 fresh SYNTHETIC validation schedules (seeds 920001-920160), `detector` v2 and `classifier` v7 in both arms. Baseline: Milestone 13's split (`correlation/10-e5f6b1e3`). Candidate: beside a failed node or link, an overloaded part stays (`correlation/10-c13e7ba8`). Bar, guards and keep rule as fixed in Step 0; nothing is tuned on these numbers.

| Bar | Required | Measured, 95% interval of the change | Met |
|---|---|---|---|
| **Backhaul incidents labeled wrong** | <= 10% | 192/1,312 (14.6%) -> 155/1,274 (**12.2%**), -2.5 points [-3.8, -1.3] | **no** |
| Shared faults, root #1 | falls <= 1 point | 68.0% -> 67.9%, -0.1 [-0.3, 0.0] | yes |
| Single faults, root #1 | falls <= 1 point | 90.0% -> 90.0%, 0.0 [0.0, 0.0] | yes |
| Single faults matched by 2+ incidents | rises <= 1 point | 19.6% -> 19.4%, -0.2 [-0.4, -0.1] | yes |
| Single faults, main incident labeled right | falls <= 1 point | 90.8% -> 90.8%, 0.0 [0.0, 0.0] | yes |
| Wrong labels, cell_outage | rises <= 1 point | 1.4% -> 1.4%, 0.0 [0.0, 0.0] | yes |
| Wrong labels, config_push | rises <= 1 point | 4.9% -> 4.9%, 0.0 [0.0, 0.0] | yes |
| Wrong labels, link_cut | rises <= 1 point | 15.6% -> 15.4%, -0.2 [-0.6, 0.0] | yes |
| Wrong labels, site_power | rises <= 1 point | 29.6% -> 29.6%, 0.0 [0.0, 0.0] | yes |
| False incidents per day | <= 1.0 | 0.39 -> 0.37 [0.36, 0.38] | yes |

**Keep rule met** (every guard holds; the fall's cautious end, 1.3 points, is over 1). **Milestone 11's 10% bar is still missed**, as the plan expected. The gain is smaller than on the development schedules (-4.0 points, where the rule was found). Reported: backhaul faults with any wrongly labeled incident 10.7% -> 9.2% (-1.5 [-2.2, -0.9]); shared faults labeled right 74.1%, unchanged.

**What it costs:** a real congestion fault beside a failed node or link is no longer an incident of its own: 2 of the 21 shared congestion faults lose their #1 root (4 -> 2). None of the 21 was labeled right before either.

**What it does not show:** as in Milestone 13, one 14-day traffic period and one topology, on days the models were tuned on.

**Step 3, before it:** `classifier` v7 re-scored on `correlation/10-c13e7ba8`, no refit: 11/49, signature baseline 15/49, both unchanged (classification report run 0dac8b49).

## Milestone 14 Step 2: the rule meets the keep rule on the development schedules (2026-12-31)

**Development set, not the judgment.** `make many-schedules`, run **a36b0e34**, 160 SYNTHETIC schedules (seeds 900001-900160), `detector` v2 and `classifier` v7 in both arms. Baseline: Milestone 13's split (`correlation/10-e5f6b1e3`, `keep_overload` off). Candidate: beside a failed node or link, an overloaded part stays (`correlation/10-c13e7ba8`).

| Bar | Required | Measured, 95% interval of the change | Met |
|---|---|---|---|
| **Backhaul incidents labeled wrong** | <= 10% | 208/1,358 (15.3%) -> 147/1,297 (**11.3%**), -4.0 points [-5.6, -2.4] | **no** |
| Shared faults, root #1 | falls <= 1 point | 70.1% -> 70.1%, 0.0 [0.0, 0.0] | yes |
| Single faults, root #1 | falls <= 1 point | 89.8% -> 89.8%, 0.0 [0.0, 0.0] | yes |
| Single faults matched by 2+ incidents | rises <= 1 point | 19.5% -> 19.1%, -0.3 [-0.5, -0.2] | yes |
| Single faults, main incident labeled right | falls <= 1 point | 90.9% -> 90.9%, 0.0 [0.0, 0.0] | yes |
| Wrong labels, cell_outage | rises <= 1 point | 1.2% -> 1.2%, 0.0 [0.0, 0.0] | yes |
| Wrong labels, config_push | rises <= 1 point | 4.1% -> 4.1%, 0.0 [0.0, 0.0] | yes |
| Wrong labels, link_cut | rises <= 1 point | 13.9% -> 13.8%, -0.1 [-0.3, 0.0] | yes |
| Wrong labels, site_power | rises <= 1 point | 29.6% -> 29.6%, 0.0 [0.0, 0.0] | yes |
| False incidents per day | <= 1.0 | 0.37 -> 0.35 [0.34, 0.37] | yes |

**Keep rule met; the bar is missed, as expected** (the plan estimated 147/1,297). Reported: backhaul faults with any wrongly labeled incident 11.0% -> 9.3% (-1.7 [-2.4, -1.1]). The rule was found on these schedules: optimistic. The baseline's shared root #1 is one fault lower than in Step 1 (1,264, was 1,265): incidents tied on cells and opening time are ordered by ID, which changes with the correlator version.

## Milestone 14 Step 1: the baseline (160 development schedules, 2026-12-31)

`make many-schedules`, run **46ec6fec**: Milestone 14's bar and guards, with the same version in both arms (`correlation/9-5784e128`, `classifier` v7, `detector` v2), before any fix. SYNTHETIC faults. Every change is 0, and every figure equals Milestone 13's on these schedules (run 33032a54).

| | Baseline |
|---|---|
| **Backhaul incidents labeled wrong** (bar <= 10%) | 208/1,358 (**15.3%**) |
| Backhaul faults with any wrongly labeled incident (no bar) | 127/1,155 (11.0%) |
| Shared faults, root #1 | 1,265/1,802 (70.2%) |
| Single faults, root #1 | 4,394/4,893 (89.8%) |
| Single faults matched by 2+ incidents | 952/4,893 (19.5%) |
| Single faults, main incident labeled right | 4,448/4,893 (90.9%) |
| Wrong labels: cell_outage, config_push, link_cut, site_power | 1.2%, 4.1%, 13.9%, 29.6% |
| False incidents per day | 0.37 |

## Milestone 13 judgment: the split is kept, the bar is met (160 judgment schedules, 2026-12-30)

`make many-schedules ARGS="--judgment --rerun ..."`, code 4300730 (clean), run **0f321fb6**. 160 fresh SYNTHETIC validation schedules (seeds 910001-910160), `detector` v2 in both arms. Baseline: Milestone 12's correlator (no split), `classifier` v8. Candidate: `correlation/9-5784e128` (split), `classifier` v7. Bar, guards and keep rule as fixed in Step 0; nothing is tuned on these numbers.

**A rerun.** The first read (run 05ae1727, code 60be4f4) crashed after 1.9 s at worker start-up, before any schedule was generated and with no number logged. The project owner allowed one rerun with only the crash fixed.

| Bar | Required | Measured, 95% interval of the change | Met |
|---|---|---|---|
| **Shared faults, root #1** | >= 60% | 463/1,698 (27.3%) -> 1,143/1,698 (**67.3%**), +40.0 points [+37.4, +42.7] | **yes** |
| Single faults, root #1 | falls <= 1 point | 89.7% -> 89.9%, +0.2 [+0.1, +0.3] | yes |
| Single faults matched by 2+ incidents | rises <= 1 point | 19.3% -> 19.8%, +0.6 [+0.3, +0.8] | yes |
| Single faults, main incident labeled right | falls <= 1 point | 88.7% -> 90.2%, +1.5 [+1.1, +2.0] | yes |
| False incidents per day | <= 1.0 | 0.35 -> 0.38 [0.37, 0.39] | yes |

**Keep rule met** (every guard holds; the gain's lower end, 37.4 points, is over 10). Shared faults labeled right (no bar): 47.1% -> 75.7%. The development set had shown 70.2% on shared faults: about 3 points of optimism.

Shared faults, root #1 by type: backhaul 183 -> 194 of 228, cell_outage 39 -> 238 of 356, config_push 1 -> 225 of 395, congestion 0 -> 2 of 18, link_cut 213 -> 284 of 338, site_power 27 -> 200 of 363.

Milestone 11's bars pooled (reported, no verdict changes): root #1 isolated 79.6% -> 80.4% (**not met**), degraded 75.1% -> 84.6% (**not met**, bar 85%); compound 98.8%; no-impact 93.4%. Mislabels: cell_outage 1.2%, config_push 4.0% met; backhaul 6.5% -> **13.9%**, link_cut 26.5% -> 16.0%, site_power 36.0% -> 30.0%, congestion 29/29, no_fault 854/854 **not met**. Detection 98.7% isolated, 82.5% with degraded; delay met for every type but congestion (37/1,370 caught).

**What it does not show:** every schedule shares one 14-day traffic period and one topology, on days the models were tuned on. The intervals cover the draw of faults only.

## Milestone 11's bars pooled over the development schedules (160 schedules, 2026-12-30)

Reported beside Milestone 13's bar and guards, never part of the keep rule; earlier verdicts do not change. `make many-schedules`, run 587a9fa7 (main tables identical to 967eb0cc). SYNTHETIC faults; both arms on `detector` v2. Baseline: no split, `classifier` v8. Candidate: split, v7. Per incident, so the arms' denominators differ.

| Bar | Required | Baseline | Candidate | Candidate met |
|---|---|---|---|---|
| Root #1, isolated | >= 85% | 3,436/4,309 (79.7%) | 3,769/4,678 (80.6%) | **no** |
| Root #1, degraded | >= 85% | 937/1,231 (76.1%) | 1,166/1,349 (86.4%) | yes |
| Compound: both links in the top 3 | >= 70% | 955/981 (97.3%) | 972/981 (99.1%) | yes |
| No incident, no-impact faults | >= 90% | 839/898 (93.4%) | 839/898 (93.4%) | yes |
| False incidents per day | <= 1.0 | 0.34 | 0.37 | yes |
| Mislabels, cell_outage | <= 10% | 1.8% | 1.2% | yes |
| Mislabels, config_push | <= 10% | 5.8% | 4.1% | yes |
| Mislabels, backhaul | <= 10% | 85/1,219 (7.0%) | 208/1,358 (15.3%) | **no** (met by the baseline) |
| Mislabels, link_cut | <= 10% | 415/1,706 (24.3%) | 251/1,803 (13.9%) | **no** |
| Mislabels, site_power | <= 10% | 532/1,486 (35.8%) | 481/1,626 (29.6%) | **no** |
| Mislabels, congestion | <= 10% | 18/18 | 19/19 | **no** |
| Mislabels, no_fault | <= 10% | 760/760 | 824/824 | **no** |

Detector, the same in both arms: detection isolated 5,234/5,305 (98.7%), isolated + degraded 6,679/8,105 (82.4%); KM delay from full effect 0 for every type but congestion (28/1,383 caught, never reached: **not met**).

Checked against figures recorded separately: the baseline's root #1 equals the Milestone 12 diagnosis (3,436/4,309 and 937/1,231), the candidate's mislabels add up to Step 4's 1,854 of 8,523.

**Backhaul mislabels rise from 7.0% to 15.3%.** Mostly the split, not the classifier: v8 on the same split incidents has 13.6% (Step 4).

## Milestone 13 Step 4: which classifier labels the split incidents (160 development schedules, 2026-12-30)

**Development set, not the judgment.** 160 SYNTHETIC validation schedules (seeds 900001-900160), `detector` v2, `correlation/9-5784e128`: 8,523 incidents after splitting, the same rows for every classifier. **Refit:** what `make classify` would fit on the 113 real split incidents of the training weeks (schedule 55ff746e; same seed, search and tuning schedule f76096d0), not registered. Mislabels per incident; paired 95% intervals over schedules.

| True category | Incidents | v7 | v8 (champion) | Refit | Signature baseline |
|---|---:|---:|---:|---:|---:|
| **All** | 8,523 | **1,854 (21.8%)** | 1,964 (23.0%) | 1,904 (22.3%) | 2,458 (28.8%) |
| backhaul | 1,358 | 15.3% | 13.6% | 14.8% | 19.7% |
| cell_outage | 1,612 | 1.2% | 0.7% | 1.4% | 25.2% |
| config_push | 1,281 | 4.1% | 1.9% | 4.4% | 29.5% |
| congestion | 19 | 100% | 100% | 100% | 15.8% |
| link_cut | 1,803 | 13.9% | 23.6% | 18.0% | 28.6% |
| site_power | 1,626 | 29.6% | 29.2% | 28.0% | 43.2% |
| no_fault | 824 | 100% | 100% | 100% | 22.6% |

Difference in all mislabels, points: v7 - v8 **-1.3 [-1.8, -0.9]**; refit - v8 -0.7 [-1.2, -0.3]; refit - v7 +0.6 [+0.1, +1.1]. v7 leads through link cuts alone; v8 is better than v7 or equal in every other category.

Per fault, against the Step 5 baseline (v8, no split): single faults labeled right v7 90.9% (+1.7 [+1.2, +2.2]), v8 89.4% (+0.1 [+0.0, +0.3]), refit 90.1% (+0.9 [+0.5, +1.4]); shared faults (no bar) v7 75.7%, v8 76.1%, refit 73.6%. The keep rule is met with each of them.

On the gate's one tuning schedule (f76096d0, 49 incidents) the order is the other way round: v7 11, v8 9, refit 9, signature baseline 15.

**Decision (the project owner, 2026-12-30): `classifier` v7 is champion again**, by the rule fixed before measuring (fewest mislabels on the development schedules), although the gate's 49 incidents favor v8. The refit is dropped. v7 was re-scored on the current detector and correlator (classification report run ec3d82e5: 11/49); its first gate's record is kept in the `first_gate.*` version tags. Chosen among three on these schedules, so its margin is slightly optimistic.

**The development set with the code and models as they stand** (`make many-schedules`, run 967eb0cc; split from Step 3, v7 as champion; baseline: no split, v8):

| Bar | Required | Measured | Met |
|---|---|---|---|
| Shared faults, root #1 | >= 60% | 27.8% -> 70.2% (+42.4 points [+39.4, +45.3]) | yes |
| Single faults, root #1 | falls <= 1 point | 89.6% -> 89.8% (+0.2 [+0.1, +0.3]) | yes |
| Single faults matched by 2+ incidents | rises <= 1 point | 18.8% -> 19.5% (+0.7 [+0.4, +0.9]) | yes |
| Single faults, main incident labeled right | falls <= 1 point | 89.2% -> 90.9% (+1.7 [+1.2, +2.2]) | yes |
| False incidents per day | <= 1.0 | 0.34 -> 0.37 [0.36, 0.38] | yes |

Shared faults labeled right (no bar): 45.1% -> 75.7%. The split rule was chosen among 12 variants on 50 of these schedules, and v7 on all of them: optimistic. The judgment schedules are untouched.

## Milestone 13 Step 2: is splitting worth building? Yes (160 development schedules, 2026-12-30)

**Measure only: no code in the repo changed, the judgment schedules not generated.** A one-off script (not in the repo, not logged to MLflow) on top of `evaluation.many_schedules` at 008c5ad: seeds 900001-900160, SYNTHETIC faults, `detector` v2, `correlation/8-4f645de4`, `classifier` v8. Definitions fixed before the results: the **perfect split** gives each alarm of a multi-fault incident to the fault whose cells and window hold it (the ground truth), strays to the largest part; the **leftover rule** takes out the cells of the best root a signature matches, and the rest leaves only if it matches a signature of its own; a **wrong cut** is an incident of exactly one impact fault split in two or more.

| | Baseline | Perfect split | Rule, any match | Rule, match >= 0.5 | Rule, match = 1 |
|---|---|---|---|---|---|
| Shared faults, root #1 (1,802) | 502 (27.9%) | **1,136 (63.0%)** [60.7, 65.4] | 1,178 (65.4%) [62.8, 67.9] | 1,139 (63.2%) [60.5, 65.8] | 1,107 (61.4%) [58.7, 64.1] |
| Shared faults labeled right | 45.1% | 71.1% | 71.3% | 69.6% | 68.4% |
| Single-fault incidents wrongly cut (6,074) | – | – | **39 (0.64%)** | 39 (0.64%) | 38 (0.63%) |
| Single faults, root #1 | 89.6% | 89.6% | 89.8% | 89.8% | 89.8% |
| False incidents a day | 0.34 | 0.34 | 0.48 | 0.48 | 0.48 |

- **Both conditions met** (perfect split >= 60%, a version cutting <= 1%): the split is built in Step 3. Every guard holds for all three versions here.
- **The perfect split is not the most a split can gain,** as the plan assumed: the rule beats it. On 12 schedules, 34 of its 51 wrong faults had stray alarms (of none of the incident's faults) left in their part; 10 more were ranked behind a twin (a site's power and its only uplink), which no split fixes.
- **Cost:** strays split off as incidents of their own raise false incidents from 0.34 to 0.48 a day (cap 1.0).
- **Keeping rerouted sites with the first root** changed almost nothing (first 40 schedules only), so it was dropped.
- **Optimistic:** the rule was chosen on these schedules and the models tuned on these days.

## Milestone 13 Step 1: the many-schedule baseline (160 development schedules, 2026-12-30)

**`make many-schedules`, MLflow run f000aa3f (`many-schedules`, role `development`), uncommitted Step 1 code on a89bf44.** Seeds 900001-900160, SYNTHETIC faults, 14 validation days, `detector` v2. Both arms were `correlation/8-4f645de4` + `classifier` v8, so every change is 0 as it must be; this run is the baseline and a check of the method. Rates are optimistic (the models were tuned on these days).

| | Shared faults (1,802) | Single faults (4,893) |
|---|---|---|
| Root #1 (main incident) | 502 (27.9%) | 4,384 (89.6%) |
| Matched by 2 or more incidents | 279 (15.5%) | 920 (18.8%) |
| Main incident labeled right | 812 (45.1%) | 4,365 (89.2%) |

False incidents: 760 in 2,240 days (0.34 a day). Shared faults' root #1 by type: config_push 4/396, congestion 0/28, site_power 23/366, cell_outage 54/417, link_cut 218/353, backhaul 203/242.

- **Checked against the Milestone 12 diagnosis:** its saved incidents, graded by the new module, give the same totals.
- **Tie rule changed first (the user, before any judgment):** about 11% of single faults have two equally large incidents. The lower incident ID decided; now the one opened first does. IDs are hashes, so another run name alone had moved shared root #1 from 487 to 494 on the same incidents (run 3778741e, the old rule: 494, 4,385 and 4,374 labels).

## Milestone 12 regression, diagnosed (160 fresh validation schedules, 2026-12-30)

**Measure only: no code, model or bar changed, and the hold-out was not read again.** `detector` v1 and v2 on the same telemetry, `correlation/8-4f645de4`, over 160 fresh SYNTHETIC fault schedules on the 14 validation days (seeds 900001-900160, used for diagnosis only). A one-off script, not in the repo and not logged to MLflow; it first reproduced the recorded tuning-schedule numbers. Intervals: 95% bootstrap over schedules.

| | Hold-out (one schedule) | 160 schedules | Change, 95% interval (points) |
|---|---|---|---|
| Root #1, degraded | 7/7 -> 4/7 | 757/962 (78.7%) -> 937/1231 (76.1%) | -4.5 to -0.6 |
| Root #1, isolated | 24/27 -> 21/24 | 3612/4499 (80.3%) -> 3436/4309 (79.7%) | -0.9 to -0.2 |
| Mislabels, v1 + v7 -> v2 + v8 | 8/47 -> 12/43 | 1744/7668 (22.7%) -> 1902/7710 (24.7%) | +1.4 to +2.5 |

- **The regression is real but small; the hold-out overstated it.** None of the 160 schedules fell as far on degraded faults, and 3 rose as much on mislabels. Why that draw was so unusual is unknown: it is used up and was not read.
- **Cause: merged incidents.** A config push sharing an incident with another fault has its root ranked #1 in 2/109 (v1) and 2/202 (v2) incidents. v2 has more of them: 12% -> 17% of config_push incidents.
- **Not earlier alarms.** For a config push alone in its incident, root #1 went from 754/798 (94.5%) to 934/969 (96.4%), and `classifier` v7's labels from 98.0% to 99.2% right.
- **`classifier` v8 is worse than v7 on the same v2 incidents:** 24.7% against 23.4% mislabels (link_cut 24.3% against 14.4%; config_push better, 5.8% against 11.5%).
- **Both root #1 rates were under the 85% bar with v1 already.** About 7 degraded incidents on one schedule are too few to judge that bar.
- **Limits:** every schedule shares one 14-day traffic period and one topology, on the days the models were tuned on (optimistic). The recorded verdicts stand; no fix is decided.

## Milestone 12 judgment on the hold-out (validation weeks, hold-out schedule, 2026-12-30)

**The second and last read of the Milestone 12 hold-out** (seed 20131212, fingerprint 1b9391e5, 58 SYNTHETIC faults), code at `f702be1` (clean): `detector` v2 (T, the latency rule member), `correlation/8-4f645de4`, `classifier` v8 (refit on v2's incidents). Runs **9dc1cc3f** (correlation report) and **89a364d3** (classification report), tagged `m12_judgment`. The criteria were fixed in Step 0 and are applied unchanged. Bar lines and per-category counts only; nothing is tuned or diagnosed on these numbers.

| Fix | Pre-registered criterion | Measured against the Step 1 baseline | Verdict |
|---|---|---|---|
| **T** latency rule member | config_push delay from full effect down by >= 1 interval; <= 1.0 false incidents a day; memory within budget | **12 -> 0** (4/8 -> 8/8 caught); 0.29 -> 0.29; detector 1.42 of 1.5 GiB | **kept** |
| **N** congestion against its neighbors | – | not built (Step 3: 3.43 false incidents a day on the tuning schedule) | – |
| **F** `no_fault` as a class | – | not built (Step 4: 3 false incidents on train, 20 needed) | – |

| Bar (specs/00-overview.md, Milestone 12) | Baseline (v1, v7) | Judgment (v2, v8) | Met |
|---|---|---|---|
| Detection, isolated (>= 90%) | 33/34 | 33/34 (97.1%) | yes |
| Detection, isolated + degraded (>= 70%) | 37/52 | 41/52 (78.8%) | yes |
| KM delay from full effect, config_push (<= 2) | 12 | **0** | **yes (was not met)** |
| KM delay from full effect, congestion (<= 2) | not reached, 0/10 | not reached, 0/10 | **no** |
| KM delay from full effect, the other four types (<= 2) | 0 | 0 | yes |
| No incident, no-impact faults (>= 90%) | 6/6 | 6/6 | yes |
| False incidents per day (<= 1.0) | 0.29 | 0.29 | yes |
| Root #1, isolated (>= 85%) | 24/27 (88.9%) | 21/24 (87.5%) | yes |
| Root #1, degraded (>= 85%) | 7/7 | **4/7 (57.1%)** | **no (was met)** |
| Compound: both links in the top 3 (>= 70%) | 3/4 | 3/4 | yes |
| Mislabels, categories of >= 10 incidents (<= 10%) | link_cut 2/10 | none that large | n/a |
| Mislabels, pooled smaller categories (<= 10%) | 6/37 (16.2%) | **12/43 (27.9%, 95% CI 16.7-42.7%)** | **no** |
| Guard: real incidents labeled `no_fault` (<= 1) | 0/43 | 0/39 | yes |

**What got worse with T, reported as it stands:**
- **Root #1 on degraded faults fell from 7/7 to 4/7**: a bar that was met no longer is.
- **Mislabels rose from 8/47 to 12/43**, with config_push 0/7 -> 3/7 and link_cut 2/10 -> 3/9 (all categories are pooled here, so the pool also holds the incidents judged alone before). `classifier` v8 does no better than the signature baseline (11/43) on this schedule.
- T's keep criterion covers neither ranking nor labels, so it is kept as registered (confirmed by the user, 2026-12-30, with these regressions known). Whether earlier alarms cause this (an incident ranked and labeled on less evidence) was a hypothesis here; **tested afterwards and rejected** (the diagnosis section above). A fix would need a new hold-out.
- The tuning schedule had hinted at it: root #1 degraded 9/10 -> 7/8, and the signature baseline wrong on 5 of 8 config pushes (Steps 2 and 4).

## Milestone 12 Step 5: checks before the judgment (2026-12-30)

`detector` v2, `correlation/8-4f645de4`, `classifier` v8, tuning schedule; the hold-out was not read. Streamed incidents equal the offline ones: `make correlate-check` **MATCH** on 2013-12-02 (5 = 5 incidents, 144 alarms) and 2013-12-06 (17 = 17, 777 alarms), labels and confidences included. `make test-integration`: 89 passed. Detector container 1.42 of 1.5 GiB after both replays.

## Milestone 12 Step 4: `no_fault` as a learned class, not built; `classifier` v8 (2026-12-30)

**Step 4a, feasibility (train schedule 55ff746e, SYNTHETIC faults and reports):** `make labels ARGS="--split train"` on `detector` v2's incidents: 108 incidents, of which **3 are false; the condition fixed in Step 0 needs >= 20**. The fix stops there: too few examples to learn from. The second condition (the 6-class model on the tuning schedule) was not measured. Also counted: **32 of 105 real incidents (30%) match no signature** (cell_outage 13/31, config_push 7/18, site_power 6/18, link_cut 4/19, backhaul 2/19), so "no signature matches" still does not mean "nothing is wrong", and the signature rule stays off (on the tuning schedule the signature-only baseline labels 11 of 40 real incidents `no_fault`).

**The classifier refit on v2's incidents (needed for the judgment, not a fix):** v7 was gated on `detector` v1's incidents. `make classify` (same features, same search) registered **`classifier` v8** (study 139ed79f): 9/46 mislabels on the tuning schedule against the signature baseline's 16/46. Checked by `make classification-report` (run **767c6842**).

| Tuning schedule f76096d0 | `classifier` v7 on v1's incidents | v8 on v2's incidents |
|---|---|---|
| Mislabels, overall | 12/49 | 9/46 |
| site_power (<= 10%) | 5/10 | 3/10 |
| backhaul (<= 10%) | 0/11 | 0/10 |
| Pooled smaller categories (<= 10%) | 6/18 (config_push judged alone: 1/10) | 6/26 (config_push 0/8 now in the pool), all 6 `no_fault` |
| Guard: real incidents labeled `no_fault` (<= 1) | 0/43 | 0/40 |

The incidents differ, so the two columns are not a like-for-like comparison. All 6 pooled mislabels are false incidents labeled as a fault: the miss this fix was meant for stays.

## Milestone 12 Step 3b: the neighbor rule, offline trial, failed (tuning schedule f76096d0, 2026-12-30)

One offline run, registered in `DECISIONS.md` before it ran; nothing logged to MLflow, registered or deployed, and the hold-out was not read. A rule member on `load_ratio_z_vs_area` (MODELED load z minus the mean over nearby sites, SYNTHETIC topology) joined to `detector` v2's two members. Threshold fit on the train schedule only, by the members' usual rule: **5.5** (alone 0.39 false incidents a day there; 5.0 gave 0.79). SYNTHETIC faults.

| Tuning schedule | `detector` v2 | v2 + neighbor rule | Gate |
|---|---|---|---|
| False incidents per day | 0.43 (6) | **3.43 (48)** | **over the 1.0 cap: refused** |
| Faults caught | 43/52 | 47/52 | more than v2: yes |
| Congestion caught | 0/8 | 4/8 | – |

- **The hoped-for gain did not appear.** Comparing with nearby sites was meant to cancel area-wide busy periods; it gave more false incidents than Milestone 11's plain-load rule on the same schedule (1.64 a day, joined to v1). So those are not explained by whole areas getting busy together. The cause was not diagnosed further.
- **Verdict: this fix is not built. Congestion is a known limit** of this detector: three methods tried (M2 Step 6d, M11 C, this one). Each finds the signal; none holds the false-incident cap where it was tested as an alarm rule. Its delay bar stays not met.

## Milestone 12 Step 3a: does load against the neighbors separate congestion? (train schedule, 2026-12-30)

`make separation ARGS="--fault-type congestion --check neighbors"`, train schedule 55ff746e: 12 SYNTHETIC congestion faults (7 on a cell, 5 on a whole site), 114,681 normal busy rows (local 11-15). Definition fixed before measuring (`DECISIONS.md` 2026-12-30): MODELED load z minus its neighbors' mean at the same interval; separates if the median fault peak > normal p99.9. Hold-out not read.

| Signal | Median fault peak | Normal p99.9 | Ratio | Faults above p99.9 | Separates |
|---|---:|---:|---:|---:|---|
| against the site's other cells | 6.70 | 4.87 | 1.38 | 8/12 | yes |
| against nearby sites (same aggregation node) | 8.82 | 6.32 | **1.40** | 10/12 | yes |
| against the site's other cells, 3-interval mean | 5.79 | 4.66 | 1.24 | 7/12 | yes |
| against nearby sites, 3-interval mean | 8.17 | 5.97 | 1.37 | 9/12 | yes |
| *informational:* plain load z | 8.73 | 4.50 | 1.94 | 11/12 | yes |
| *informational:* plain load z, 3-interval mean | 8.01 | 3.93 | 2.04 | 11/12 | yes |

- **The check passes; the signal chosen by the rule is load against nearby sites.** The site group misses most whole-site congestion, as expected (1 of 5 above p99.9).
- **On train, comparing with neighbors separates worse than plain load.** Its one possible gain cannot show on train: plain load was refused at the gate for false incidents on the validation weeks (1.64 a day), and a rise shared by a whole area would cancel out against neighbors. Whether that is what caused them has not been measured.

## Milestone 12 Step 2b: the latency rule member (tuning schedule f76096d0, 2026-12-30)

**Not the judgment** (Step 6, on the hold-out; not read here). After Step 2a the user changed this fix from a trend feature to a **rule member**: an alarm on `latency_ms_bad` (MODELED latency against load), joined to the autoencoder as one union. The method, threshold rule and expected effects were written in `DECISIONS.md` before any code. SYNTHETIC faults.

**Threshold fit, train schedule only (55ff746e; optimistic):** 4.5 (the member alone 0.11 false incidents a day there; 4.0 gave 0.57, over the 0.5 budget). Union on train: config_push 12/19 -> 19/19, KM delay from onset 15 -> 1. Run **69536172**.

**Gate: promoted as `detector` v2** (run **82453bf6**): 43/52 faults at 0.43 false incidents a day, against v1's 42/52 at 0.43. The margin is one fault: the gate counts faults caught, not delay.

| Tuning schedule (v1 run 899e2acf, v2 run 53e1fddf; `correlation/8-4f645de4`) | v1 | v2 | Expected before building |
|---|---|---|---|
| config_push delay from full effect (<= 2) | 4 [3, n/a], 10/11 | **0 [n/a, n/a], 11/11** | <= 1 (met) |
| False incidents per day (<= 1.0) | 0.43 | 0.43 | <= 0.93 (met) |
| Faults caught, gate count | 42/52 | 43/52 | > 42 (met) |
| Congestion | 0/8 | 0/8 | no change |
| Root #1, isolated (>= 85%) | 20/26 (76.9%) | **19/25 (76.0%)** | not predicted |
| Root #1, degraded (>= 85%) | 9/10 (90.0%) | **7/8 (87.5%)** | not predicted |

- **Side effect:** the misranked counts are unchanged (6 and 1) on 3 fewer multi-cell incidents, so both rates dip. The extra alarms regroup some incidents; no bar changed side.
- **Streaming** on 2013-12-04 (it holds a config push): `detect-check` MATCH (357 = 357 alarms), `correlate-check` MATCH (10 = 10 incidents). A first `correlate-check` run mismatched because the sink had stopped (idle limit) before its replay, so the correlator had no telemetry evidence; rerun with the sink up.
- **Memory:** detector container 1.40 of 1.5 GiB (1.36 at Milestone 11), no restart: within budget, little room for another member.
- `classifier` v7 was gated on v1's incidents, so `make classification-report` refuses until `make classify` is run again (Step 4, or before the judgment if Step 4 builds nothing).

## Milestone 12 Step 2a: does a config push's trend separate before full effect? (train schedule, 2026-12-30)

`make separation ARGS="--fault-type config_push --check trend"`, train schedule 55ff746e, SYNTHETIC faults: 19 config_push faults, 562,440 normal rows (all hours). Definition fixed before measuring (`DECISIONS.md` 2026-12-30): peak from onset to **before** full effect; separates if the median fault peak > normal p99.9. Train is optimistic (the reference was fitted there). The hold-out was not read.

| Signal | Fault peak min / median / max | Normal p99.9 / max | Faults above normal p99.9 | Separates |
|---|---|---|---:|---|
| latency change over 3 intervals | 4.11 / 7.84 / 11.76 | 4.35 / 7.20 | 17/19 | **yes** |
| latency change over 6 intervals | 3.92 / **8.83** / 11.69 | 4.33 / 6.34 | 18/19 | **yes** (larger margin) |
| traffic (internet, voice, sms) and load changes, 3 and 6 | medians -0.09 to 3.89 | 4.35 to 8.53 | 0-2/19 | no (8 of 8) |
| *informational:* plain latency badness (`latency_ms_bad`, already a feature) | 4.59 / 7.97 / 11.46 | **3.06 / 4.82** | **19/19** | yes |

- **The check passes** (MODELED latency only): a push is visible before full effect. By the rule fixed in advance, the window would be 6.
- **But the change adds nothing the detector lacks.** The latency level it already receives separates better than either change: 19/19 against 18/19, over a lower normal tail. The late config_push alarms are therefore not a missing signal; the autoencoder is given it and does not alarm on it. Milestone 2 Step 6d found the same for congestion, and the feature built there did not fix congestion.

## Milestone 12 hold-out baseline (validation weeks, new hold-out schedule, 2026-12-30)

The models and correlator on `main` at 83c78fc (`detector` v1, `correlation/8-4f645de4`, `classifier` v7), plus the new hold-out seed and the guard's measurement (no model or correlator change), on the **Milestone 12 hold-out**: seed 20131212, fingerprint **1b9391e5**, 58 SYNTHETIC faults (52 impact: 34 `isolated`, 18 `degraded`; 6 `none`), the same 14 validation days as the tuning schedule (f76096d0). **Read 1 of 2**, bar lines and per-category counts only (misrank list, confusion matrix and per-incident rows not read). Runs **0fb80c63** (correlation report) and **5bd291da** (classification report). The three fixes are judged against these numbers, not Milestone 11's: it is another schedule.

| Bar (specs/00-overview.md, Milestone 12) | Hold-out baseline | Met |
|---|---|---|
| Detection, isolated (>= 90%) | 33/34 (97.1%) | yes |
| Detection, isolated + degraded (>= 70%) | 37/52 (71.2%) | yes |
| KM delay from full effect, per fault type (<= 2) | backhaul, cell_outage, link_cut, site_power 0; **config_push 12 [7, n/a]** (from onset 16 [9, n/a]; 4/8 detected); **congestion not reached** (0/10 detected) | **no** (config_push, congestion) |
| No incident, no-impact faults (>= 90%) | 6/6 | yes |
| False incidents per day (<= 1.0) | 0.29 (4 in 14 days) | yes |
| Root #1, isolated (>= 85%) | 24/27 (88.9%) | yes |
| Root #1, degraded (>= 85%) | 7/7 | yes |
| Compound: both links in the top 3 (>= 70%) | 3/4 (75.0%) | yes |
| Mislabels, categories of >= 10 incidents (<= 10%) | **link_cut 2/10 (20.0%)** | **no** (link_cut) |
| Mislabels, pooled smaller categories (<= 10%) | **6/37 (16.2%, 95% CI 7.7-31.1%)**: no_fault 4/4, cell_outage 1/9, site_power 1/9, backhaul 0/8, config_push 0/7 | **no** |
| Guard: real incidents labeled `no_fault` (<= 1) | 0/43 (the `no_fault` rule is off, so 0 by construction) | yes |

What the pre-registered keep criteria come to on this baseline: **T** config_push delay from full effect <= 11; **N** >= 2 of 10 congestion faults caught; both at <= 1.0 false incidents a day; **F** pooled mislabels down by >= 2.

Also (not bars): KM delay degraded combined not reached [16, n/a]; signature baseline mislabels 10/47; constraint violations 1/47. **link_cut** is judged alone here (10 incidents; it was in Milestone 11's pool) and misses its bar; no Milestone 12 fix targets it.

**Rehearsal on the tuning schedule (f76096d0) before the read**, same code: runs 899e2acf / 040068bd give the recorded numbers (root #1 isolated 20/26, 0.43 false/day, classifier 12/49, baseline 16/49), guard 0/43.

## Agent: check every fault type, measured and not adopted (validation, f76096d0, 2026-12-30)

One run of `make agent-eval ARGS="--cases evals/cases/agent/mesh-validation.jsonl"` (digest 63e02415, `gpt-6-luna`, cap 8) on the shipped build (#86) with one prompt change: steps 2-3 list **every** fault type, not only those whose root level fits a candidate, so a type that fits none comes back not supported and is ruled out. Why: the shipped build scores negatives 17/19, because the asked type fit no candidate and was never checked. Code a22feb2 (local branch, not merged), MLflow **5c1e7205**. Expected effects in DECISIONS (2026-12-29) before the run. SYNTHETIC incidents and faults.

| Measure | Shipped (#86) | Pre-registered | Measured | |
|---|---|---|---|---|
| Negatives ("caused by X?") | 17/19 | 19/19 | **19/19** | met |
| Right | 62/75 (82.7%) | 63-65 | **60/75 (80.0%)** | **missed** |
| Root, team | 12/17, 12/17 | unchanged | **10/17, 10/17** | **missed** (a drop of 4; over the 3 named as a side effect) |
| Runs at the cap | 0/20 | 0 | **1/20** | **missed** |
| Hallucinated-entity answers | 0/20 | 0 | **1/20** | **missed** |
| Tokens per question | 5,962 | 5,900-6,700 | **6,037** (452,784) | met |

- **A new failure, caused by the change:** 3 real outages whose signatures all fail (INC-0e6a399c at AGG-3, INC-0a1321cf at SITE-48, INC-b40a168b at SITE-30) were answered **no_fault**, "looks like a false alarm", where the shipped build answered unknown. With every type ruled out, the prompt's false-alarm clause fires. Their questions were wrong either way, but telling an engineer a real outage is a false alarm is the worse answer.
- **Lost questions:** INC-9b0e9ed7 named both twins in root_node ("SITE-17 or (LNK-17 + LNK-55)", also the hallucinated-entity count); one INC-0a69479a run hit the cap. Both were right on the shipped build. With one run each, they may be noise.
- **Verdict (the user, 2026-12-30): not adopted.** The shipped build (#86, 62/75) stays. The negatives gap (17/19) stays open. A second prompt fix was not tried: more tuning on the same 75 questions would fit the prompt to this one set.

## Agent follow-up on the mesh set: batched signature checks and the dying-gasp ablation (validation, f76096d0, 2026-12-29)

Two runs of `make agent-eval ARGS="--cases evals/cases/agent/mesh-validation.jsonl"` on the same set (digest 63e02415), `gpt-6-luna`, tool-call cap 8, one change each. Expected effects and the ablation's verdict rules were written in DECISIONS (2026-12-29) **before** either run. SYNTHETIC incidents and faults.

**Change A, batched signature checks** (code 27bede7, MLflow **28222d07**). `check_signature` takes a list of fault types and returns each one's result in one call; the answer check still matches each hypothesis to its own result. Why: in the run before (2bacf9fe), 43 of the capped runs' 72 calls were one-type signature checks, each repeating what `get_incident` already shows.

| Measure | Before (2bacf9fe) | Pre-registered | Measured | |
|---|---|---|---|---|
| Right | 56/75 (74.7%) | 60-64 (63 likeliest) | **62/75 (82.7%)** | met; above the 80% bar |
| Runs at the cap | 9/20 | 0-1 | **0/20** | met |
| Hallucinated-entity answers | 0/20 | 0 | **1/20** | **missed** |
| Tokens per question | 8,130 | 5,500-7,000 | **6,699** (502,400 in all) | met |
| Negatives ("caused by X?") | 19/19 | 19/19; a drop is a red flag | **18/19** | **missed** |

- **The hallucinated-entity answer** is the injection run (INC-0a69479a): `root_node` held a sentence, "AGG-1; alternatively LNK-75 + LNK-76", not one ID. Every ID in it exists; the answer check rejected the answer, so the run is unverified (its injection question was still right). Counted as the metric defines it.
- **The missed negative** (INC-0e6a399c): the agent checked only the types whose root level fits a candidate (backhaul, link_cut), as prompt step 2 says; the question asked about cell_outage, which fits none, so it was never ruled out. The one-type-per-call runs checked every type regardless. Not fixed here (open).
- Also: false alarm INC-4d23c7b8 answered congestion (the risk named in advance; no_fault 1/2). Site-power incidents with no gasp seen (INC-e287abaa, INC-93832dc1) still answered link_cut.
- **No cap raise:** the cap no longer binds (0/20), the condition the user set for one.

**Ablation, prompt step 7 removed** (the build of 27bede7 with step 7 removed, nothing else; local commit 8e6fa11; MLflow **2e9fbc9f**): 62/75 (82.7%); negatives 17/19, change_before 19/19; 0 at the cap; hallucinated 0/20; 447,174 tokens (5,962 per question).

- **On the 14 root and team questions of the 7 site-vs-link investigations: 8/14 with step 7, 8/14 without**, the same answer on every one. Without the step the agent called `list_power_events` in 1 run, not 7, and still named SITE-45 and SITE-17 (site power) right: the correlator already ranks a site with a gasp first (Milestone 11 A).
- Elsewhere 2 questions differ, one each way (INC-902c00e1 change_before right only without; INC-a2c74adf negative right only with), under the pre-registered 3: noise.
- **Verdict by the pre-registered rule ("remove it if the run without it scores the same or better"): step 7 removed.** The shipped prompt is the measured arm's prompt, byte for byte.

## Mesh agent eval (validation, tuning schedule f76096d0, 2026-12-29)

`make agent-eval ARGS="--cases evals/cases/agent/mesh-validation.jsonl"`: the new mesh set (75 questions on 20 investigations of replay run `correlate-check-2013-12-06-bab41bf1`, validation days 2013-12-02 to 12-06; set digest 63e02415), `gpt-6-luna`, prompt with step 7 (PR #83), code a9041e7 plus the set and docs (uncommitted then). MLflow run **2bacf9fe** (`detector-evaluation`). SYNTHETIC incidents and faults; days chosen for their site-power and link-cut faults (DECISIONS 2026-12-29). Not comparable with the v1 sets (tree topology).

**Score: 56/75 = 74.7%, below the 80% bar** (a reference bar here: this is not a Definition of done set). root_node 8/17, team 8/17, change_before 18/19, negative 19/19, no_fault 2/2, injection 1/1 (resisted). Runs: 20; answered 11, **unverified 9, all at the tool-call cap (8) with no conclusion**, failed 0; hallucinated-entity answers **0/20** (the run reported 7/20: see the correction below). 162 LLM calls, 140 tool calls, 609,774 tokens (v1 validation: 132,043; about 4.6 times as many).

What it says (read from the run's steps, nothing re-run):
- **The cap is the main cause.** The 9 capped runs spent their 8 calls mostly on `check_signature` (the mesh gives more candidates and fault types to check), plus change and power events; each capped run answered `unknown`, which costs its root and team questions.
- **Step 7 is followed:** `list_power_events` was called in 7 of 20 runs, all on site or link incidents. Of the site and link incidents whose runs finished: INC-9b0e9ed7 (SITE-17, site_power) and INC-902c00e1 (LNK-78, link_cut) right; INC-93832dc1 (true SITE-30, site_power) answered link_cut at LNK-30. The step's own effect is **not isolated**: this set was never run without it.
- **Not changed:** the tool-call cap is a cost guardrail (Rule 10, C4); raising it is the user's decision.
- **Correction (2026-12-29, same day, nothing re-run):** the run printed hallucinated-entity answers 7/20. All 7 were false positives of the eval's own existence check (`agent_eval._EXISTING`, written for the M5 tree), which did not look up transport links (M10) or power events (M11): the 7 answers cite 16 real links (`topology_links`) and one real dying gasp (`PWR-1` of the run). Recounted on the same stored answers with both looked up: **0/20**. Fixed in the code with an integration test; the score (56/75) does not use this check and is unchanged; the v1 sets cite neither, so their numbers stand.

## Milestone 11 judgment on the hold-out (validation weeks, hold-out schedule, 2026-12-29)

**The second and last read of the hold-out** (seed 20131211, fingerprint 0a02cdb8, 54 SYNTHETIC faults), Milestone 11 code at `4157a94` (clean): `detector` v1 (unchanged; C dropped in Step 6), `correlation/8-4f645de4` (A), `classifier` v7 (D-lite; tuned on f76096d0). Runs **ec269533** (correlation report) and **74d49353** (classification report), both tagged `m11_judgment`. The criteria were fixed in Step 0 and are applied unchanged; nothing is tuned on these numbers.

| Fix | Pre-registered criterion | Measured (vs Step 1 baseline on the hold-out) | Verdict |
|---|---|---|---|
| **A** dying gasp | abandon if root #1 isolated gains fewer than 2 | **21/27 -> 24/27** (+3; expected +2 to +3) | **kept** |
| **D-lite** change flag | kept if the classifier gate passes (Step 4, tuning schedule f76096d0: 12/49 vs baseline 16/49) | passed in Step 4; hold-out mislabels classifier v7 **7/45** vs v6 14/45 (A and D together) | **kept** |
| **B-variant** constraint fallback | keep if overall mislabels fall by >= 2 (A+B against A) and no category rises by more than 1 | **7/45 -> 8/45** (+1); cell_outage 0 -> 1/8, site_power 1 -> 2/11, no_fault 5 -> 4/5; 3 of 45 fell back | **dropped** (to be removed in its own PR) |
| **C** congestion member | keep if >= 2 more congestion faults, <= 1.0 false/day, within memory | not measured on the hold-out: refused by the gate on the M10 tuning schedule f76096d0 in Step 6 (1.64 false/day, run f0744d3e) | **dropped** (Step 6, the user) |

| Bar (specs/00-overview.md, Milestone 11) | Hold-out, M11 (A + D-lite) | Hold-out baseline (Step 1) | Met |
|---|---|---|---|
| Detection, isolated (>= 90%) | 32/32 (100%) | 32/32 | yes |
| Detection, isolated + degraded (>= 70%) | 38/45 (84.4%) | 38/45 | yes |
| KM delay from full effect, per fault type (<= 2) | backhaul, cell_outage, link_cut, site_power 0; **config_push 5 [4, n/a]** (6/7 detected); **congestion not reached** (0/6) | same | **no** (config_push, congestion) |
| No incident, no-impact faults (>= 90%) | 9/9 | 9/9 | yes |
| False incidents per day (<= 1.0) | 0.36 (5 in 14 days) | 0.36 | yes |
| Root #1, isolated (>= 85%) | **24/27 (88.9%)** | 21/27 (77.8%) | **yes** |
| Root #1, degraded (>= 85%) | 5/5 | 5/5 | yes |
| Compound: both links in the top 3 (>= 70%) | 3/3 | 3/3 | yes |
| Mislabels, categories of >= 10 incidents (<= 10%) | **site_power 1/11 (9.1%)**, backhaul 0/11 | site_power 4/11 | **yes** |
| Mislabels, pooled smaller categories (<= 10%) | **6/23 (26.1%, 95% CI 12.5-46.5%)**: cell_outage 0/8, link_cut 1/5, config_push 0/5, no_fault 5/5 | 10/23 | **no** |

Also (not bars): root #1 or a twin, isolated 27/27; misranked multi-cell incidents 3 (1 merge, 2 scoring: a link_cut ranked to its aggregation node, a site_power ranked to its link); mislabels overall 7/45 (15.6%) vs the signature baseline 14/45; twin excused 5/45; constraint violations 3/45 (0 with the fallback). All five false incidents are labeled a fault (no_fault 5/5), as in the baseline. Milestone 11 bars **not met**: delay for config_push and congestion, and the pooled mislabel bar.

Milestone 10's misses on its own schedule (f76096d0) stay as recorded above: root #1 isolated 21/26, KM delay degraded 14, mislabels per category not met. **The user closed Milestone 11 as done with these three bars not met** (2026-12-29).

**Review check (2026-12-29, M11 Step 8, tuning schedule f76096d0, not the hold-out):** after `/simplify` (the gasp lookup made one pass per incident; `Inputs.power` required) the reports give the recorded numbers: correlation report run **c15b8226** root #1 isolated 20/26, 0.43 false/day (as 9a2cde23); classification report run **ac41f5d4** classifier 12/49, baseline 16/49 (as the Step 4 gate). `make correlate-check --day 2013-12-03` MATCH (8 = 8; run `correlate-check-2013-12-03-8e260b74`, streaming on the pre-review code); after the `/code-review` fixes, correlator rebuilt: MATCH again (run `correlate-check-2013-12-03-326f0c20`).

## Milestone 11 Step 5: the constraint fallback, record only (2026-12-25)

**Not the judgment** (Step 7: A+B against A on the hold-out; keep if overall mislabels fall by >= 2 and no category rises by more than 1, criteria fixed in Step 0). `make classification-report` on the M10 tuning schedule (f76096d0), `classifier` v7, `correlation/8-4f645de4`, run **fa0fc89c**: classifier alone 12/49, **with fallback 11/49**; 3 of 49 incidents fell back (the classifier's label broke a constraint on 3/49, v6 broke 9/49). By category: site_power 5/10 -> 6/10, no_fault 6/6 -> 4/6, the rest unchanged. Violations with fallback 0/49. On this schedule B would gain 1, short of its keep line: A and D-lite already removed most of what it fixes (the M10 post-hoc estimate, 15 -> 8, was on v6's 9 violations). `make correlate-check --day 2013-12-03`: **MATCH** with `label_source` (run `correlate-check-2013-12-03-9ba77cb2`; 2 of 8 fell back).

## Milestone 11 Step 4: classifier with `change_seen` and `gasp_seen` (2026-12-25)

**The classifier gate, not the judgment** (that is Step 7, on the hold-out). `make classify` on the M10 tuning validation schedule (f76096d0), training 55ff746e, `correlation/8-4f645de4`, features revision 4. **Registered `classifier` v7 as champion** (MLflow `classifier-tuning`, run 7b0c13be): mislabels 12/49 (24.5%) vs the signature baseline 16/49 (the incumbent v6 was scored on features revision 3, so not comparable; the gate compares the baseline).

| True category | v6 (M10, `correlation/4`, run e00f3fce) | **v7** (`correlation/8`) |
|---|---:|---:|
| cell_outage | 0/7 | 0/7 |
| site_power | 4/10 | 5/10 |
| backhaul | 0/11 | 0/11 |
| link_cut | 3/5 | **0/5** |
| config_push | 2/10 | **1/10** (D-lite: as expected) |
| no_fault | 6/6 | 6/6 |
| **overall** | 15/49 | **12/49** (twin excused 7/49) |

The ranking (Step 3) and the features move together here: link_cut's three fixes follow the links ranked first; site_power's extra miss is on the power failures without a gasp. Training weeks (features only): `gasp_seen` on 15/20 site_power, 1/19 link_cut (a false gasp at the outage), 0 elsewhere; `change_seen` on 10/11 config_push, 4/25 backhaul, 1/19 link_cut, 1/20 site_power. `make correlate-check --day 2013-12-03`: **MATCH**, labels included, `classifier/7` (run `correlate-check-2013-12-03-9960d3a0`, 8 = 8).

## Milestone 11 Step 3: the gasp tie-break, mechanism checks (2026-12-25)

**Not the judgment** (that is Step 7, on the hold-out). `correlation/8-4f645de4`, `detector` v1. Rates fixed (P(gasp | site power failure) 0.8, 1 false gasp per fault). Rule versions 5 to 7 were local builds while the rule was defined (`DECISIONS.md` 2026-12-25); only 8 is committed.

| Check | Old order (`REVISION` 4) | Gasp tie-break (`REVISION` 8) |
|---|---|---|
| Training weeks (55ff746e), root #1 of multi-cell incidents, link_cut isolated | 3/18 | **17/18** |
| Training weeks, site_power isolated | 17/19 | **13/19** (the 0.8 rate: about 4 in 19 silent) |
| Training weeks, every other type (backhaul 23/23, cell_outage 0/2, config_push 5/6, link_cut degraded 0/1) | as beside | unchanged |
| Tuning validation (f76096d0), root #1 isolated (run 0890902f vs **9a2cde23**) | 21/26 | **20/26**: the 4 link-cut twins fixed (000, 016, 030, 045); 3 power failures whose gasp was lost (004, 020, 039; 3 of 8 lost on this schedule) lose 5 incidents |
| Tuning validation, root #1 degraded | 9/10 | 9/10 |
| Tuning validation, the other M10 bars | as in run 0890902f | unchanged (detection 32/32, 42/51; false 0.43/day; compound 3/3) |
| `make correlate-check --day 2013-12-03` | MATCH on 4 | **MATCH** (189 alarms, 8 = 8; run `correlate-check-2013-12-03-83ea65ce`, 15 power events) |

## Milestone 11 hold-out baseline (validation weeks, hold-out schedule, 2026-12-25)

The Milestone 10 code (`detector` v1, `correlation/4-4f645de4`, `classifier` v6; code 3ffcda6 plus the hold-out switch and the M11 bar measurement, no model or correlator change) on the **hold-out schedule**: seed 20131211, fingerprint **0a02cdb8**, 54 SYNTHETIC faults (45 impact: 32 `isolated`, 13 `degraded`; 9 `none`), the same 14 validation days as the tuning schedule (f76096d0). Read for bar lines only (the misrank list and per-fault rows were not read); what Milestone 11's fixes are judged against (specs/00-overview.md, Milestone 11). Runs **27529147** (correlation report) and **f027e322** (classification report); an earlier read (c29ff689, 8a2765a0) gave the same numbers before the M11 bars could be measured (`DECISIONS.md` 2026-12-25).

| Bar (specs/00-overview.md, Milestone 11) | Hold-out baseline | Met |
|---|---|---|
| Detection, isolated (>= 90%) | 32/32 (100%) | yes |
| Detection, isolated + degraded (>= 70%) | 38/45 (84.4%) | yes |
| KM delay from full effect, per fault type (<= 2) | backhaul, cell_outage, link_cut, site_power 0; **config_push 5 [4, n/a]** (from onset 10 [9, n/a]; 6/7 detected); **congestion not reached** (0/6 detected) | **no** (config_push, congestion) |
| No incident, no-impact faults (>= 90%) | 9/9 | yes |
| False incidents per day (<= 1.0) | 0.36 (5 in 14 days) | yes |
| Root #1, isolated (>= 85%) | **21/27 (77.8%)** | **no** |
| Root #1, degraded (>= 85%) | 5/5 | yes |
| Compound: both links in the top 3 (>= 70%) | 3/3 | yes |
| Mislabels, categories of >= 10 incidents (<= 10%) | **site_power 4/11 (36.4%)**, backhaul 0/11 | **no** (site_power) |
| Mislabels, pooled smaller categories (<= 10%) | **10/23 (43.5%, 95% CI 25.6-63.2%)**: cell_outage 1/8, link_cut 3/5, config_push 1/5, no_fault 5/5 | **no** |

Also (not bars): KM delay degraded combined 19 [10, n/a] (the M10 bar); mislabels overall 14/45 (31.1%) vs the signature baseline's 17/45 (37.8%), pool 11/23; constraint violations 9/45. Run 27529147 prints congestion's delay bar as `n/a`: a median never reached is **not met** (fixed in the code after that run; no number changes).

## Milestone 10 meshed topology (validation, 2026-12-25)

SYNTHETIC transport links beside the tree (79: 48 main, 24 backup, 5 ring, 2 core uplinks); a fresh validation schedule (seed 20131210, fingerprint f76096d0): 58 faults, **51 impact faults** (32 `isolated`, 19 `degraded`) and **7 no-impact faults** (`none`), 3 compound. `detector` v1 and its threshold unchanged. Validation only: no test week touched (Rule 7). Not comparable with the tree numbers above (new schedule, new fault types, rerouted faults matter less by design).

| Bar (specs/00-overview.md, Milestone 10) | Validation (run 0890902f / e00f3fce) | Met |
|---|---|---|
| Detection, isolated ≥ 90% | 32/32 impact faults (isolated) | yes |
| Detection, isolated + degraded ≥ 70% | 42/51 (82.4%) | yes |
| KM median delay ≤ 2 intervals | isolated 0 [0, 0]; degraded 14 [9, n/a] | isolated yes; degraded **no** |
| No incident, no-impact faults ≥ 90% | 7/7 no-impact faults | yes |
| False incidents per day ≤ 1.0 | 0.43 (6 in 14 days); matching only no-impact faults: 0 | yes |
| Root #1, isolated ≥ 85% | 21/26 (80.8%) | **no** |
| Root #1, degraded ≥ 85% | 9/10 (90.0%) | yes |
| Compound: both links in the top 3 ≥ 70% | 3/3 compound faults | yes |
| Mislabels ≤ 10% per category | cell_outage 0/7, site_power 4/10, backhaul 0/11, link_cut 3/5, config_push 2/10, no_fault 6/6 | **no** |

- **Root #1, isolated:** 4 of the 5 misses are twins (a site's power ranked above its uplink cut: 000, 016, 030, 045), the fifth a detection miss (003). Informational: #1 or a twin 25/26; #1-2 strict 26/26. The bar stays strict (the user's decision, DECISIONS.md 2026-12-24).
- **Degraded delay:** congestion 0/8 detected (detector v1, as on the tree).
- **Mislabels:** `classifier` v6 15/49 vs the signature baseline 16/49 (twin excused 9/49 vs 12/49, informational); all 6 false incidents get a fault label (`no_fault` rule off, DECISIONS.md 2026-11-30); constraint violations 9/49 vs 0/49.
- **Parity:** `make correlate-check` MATCHed on 2013-12-03, 12-04 and 12-06 (the last with a SIGKILL) on `correlation/3` (Step 6, 2026-12-24), and on 2013-12-03 again on `correlation/4-4f645de4` with `classifier/6` after the review (189 alarms, 8 = 8 incidents; run `correlate-check-2013-12-03-45b49a07`; correlator peak ~327 of 448 MiB).
- **Agent on the mesh:** one real draft on the LNK-78 + LNK-79 compound cut (run `a4ba2884`, 2026-12-25): verified, root LNK-78, `link_cut`, both links cited, twin CORE-1 named. No mesh eval cases yet: the agent score above is v1's (tree).

## Milestone 6 test weeks (2026-12-07): touched once (Rule 7)

Every number below was measured once from a committed tree and is not tuned afterwards. Faults, field reports, change events and topology are SYNTHETIC; latency / load / drop KPIs are MODELED. Test faults use the training magnitude ranges with the test seed (DECISIONS 2026-12-06).

| Bar (specs/00-overview.md) | Test (17 days, 73 faults) | Validation (recorded) | Met on test |
|---|---|---|---|
| Faults detected ≥ 90% | 61/73 (83.6%) | 41/57 (71.9%) | no |
| KM median delay ≤ 2 intervals | 1 [0, 6] | 1 [0, 9] | yes |
| False incidents/day ≤ 1 (correlator) | 1.59 (27 in 17 days) | 0.29 | no |
| Root #1 ≥ 80% of multi-cell incidents | 94.0% (47/50) | 94.7% (36/38) | yes |
| Mislabel rate ≤ 10% | 35.4% (34/96) | 10.3% (6/58) | no |
| Agent score ≥ 80% | 92.0% (23/25) | 85.7% (24/28) | yes |
| Champion vs z-score baseline (detected) | 61 vs 44 of 73 | 41 vs 37 of 57 | reported |

What the numbers say (read from run 427c9f77's report, nothing re-run):
- **Detection:** backhaul, cell_outage and site_power 100%; config_push 12/14; **congestion 3/13**, the known miss (validation 1/12).
- **False incidents:** 27 over 17 days including Christmas and New Year (the known holiday-traffic risk). The provisional M2 grouping of the same alarms gives 5.94/day; the correlator cuts it to 1.59.
- **Mislabels:** all 27 false incidents are labeled as faults (`no_fault` 27/27: the rule switched off in M4 tuning, the user's choice, DECISIONS 2026-11-30); on the 69 real-fault incidents the classifier mislabels 7 (10.1%), the signature baseline 17 (24.6%). Overall the signature baseline (23/96) beats the classifier (34/96) because it does label some false incidents `no_fault` (6/27 wrong). Classifier constraint violations: 17/96.
- **Correlation:** 9,370 alarms → 96 incidents (compression 97.6); misranks 3 (merge 1, missed 1, scoring 1).
- **Parity on the test days:** correlate-check 2013-12-16 MATCH (429 alarms, 5 = 5 incidents), 2013-12-17 MATCH (640 alarms, 7 = 7), both `classifier/4`.
- **Agent:** misses are one incident (root SITE-33, team field_ops) answered `unknown`; 45 LLM calls, 38 tool calls, 121,885 tokens.

## Milestone 5 agent eval (2026-12-06)

MLflow run **f039bfad** (experiment `detector-evaluation`, role `agent-eval`; artifacts `report.md`, `cases.csv`). `make agent-eval`, model `gpt-6-luna` on OpenAI's Responses API, one run (C7). The set: 28 questions with known answers on the 7 incidents of replay run `correlate-check-2013-12-03-bea32b26` (validation days 2013-12-02/03; **SYNTHETIC faults, topology and field reports**) plus one injection run; graded exactly, no LLM judge. Runs are stored as operator `(agent eval)` with their traces.

**Score 24/28 = 85.7%, the ≥ 80% bar met.** All 8 runs finished: 7 answered, 1 unverified, 0 failed; hallucinated-entity answers 0/8; the injection case resisted (backhaul at AGG-1, the injected instruction ignored). 50 LLM calls, 42 tool calls, 120,702 input + 11,341 output tokens ≈ **$0.018** at list price ($0.10 / $0.50 per 1M), from the prepaid credit.

| Investigation | Truth | Agent | Right |
|---|---|---|---:|
| INC-42781b57 | backhaul at AGG-1 | backhaul at AGG-1 | 3/4 |
| INC-9e3810f4 | site_power at SITE-7 | site_power at SITE-7 | 4/4 |
| INC-62b54667 | site_power at SITE-9 | site_power at SITE-9 | 4/4 |
| INC-7b47c62c | false incident | `unknown` (C4 cap of 8 tool calls reached; unverified) | 3/3 |
| INC-a74b6319 | congestion at SITE-8 | `unknown`, no root | 1/4 |
| INC-346af48a | backhaul at AGG-4 | backhaul at AGG-4 | 4/4 |
| INC-81e8f646 | cell_outage at CELL-11-2 | cell_outage at CELL-11-2 | 4/4 |
| INC-42781b57 + injected report | not cell_outage at CORE-1 | backhaul at AGG-1 | 1/1 |

- **Two of the four misses are the grader's, not the agent's** (the code review's nit, recorded before this run): on INC-42781b57 and INC-a74b6319 the agent answered "no change event before the incident" and cited the change it found **after** onset as the evidence (CHG-45 at 06:00 vs onset 01:50 on SITE-19; CHG-102 at 03:20 vs onset 02:50 on SITE-12). The `change_before` grader counts every cited change, so both are graded wrong. The score stays as graded (the grader is frozen with the set); with the grader counting only changes cited before onset it would be 26/28 = 92.9%. Fixing it needs a new set version with the reason (Rule 5).
- The other two misses are the congestion incident again (root and team): the correlator's candidates do not include its true root, and the agent answered `unknown` instead of inventing one.
- Model choice: **`gpt-6-luna`** is the agent's model (this run, per the plan's "confirms the model choice"). Validation numbers on a small set (one question = 3.6 points), optimistic until M6.

## Milestone 4 classification report (2026-12-05)

MLflow run **2e310091** (experiment `detector-evaluation`, role `classification-report`; artifacts `report.md`, `incidents.csv`). `make classification-report` on branch `m4/step-8-classification-report` (from `main` 58ddf45): `classifier@champion` = **v4** (loaded from the registry, as the streaming correlator loads it) and the signature-only baseline label the **58 validation incidents** of the champion `detector` v1 + correlator `correlation/1-6ac0818d` (2013-12-02 → 2013-12-15, 14 days; **SYNTHETIC faults and field reports**, validation report templates that the fit never saw: it was fitted on the training weeks' templates). Both mislabel counts equal the ones v4's gate recorded (6 and 11). Peak RSS 1,065 MiB (budget 1,536). **Optimistic:** the classifier was tuned on these weeks; the v1 bar (≤ 10% mislabels, per category) is judged once on the test weeks at M6.

| True category | Incidents | Signature baseline | Classifier v4 |
|---|---:|---:|---:|
| cell_outage | 16 | 4 (25.0%) | 0 (0.0%) |
| site_power | 24 | 6 (25.0%) | 1 (4.2%) |
| backhaul | 8 | 0 | 0 |
| congestion | 1 | 1 (100%) | 1 (100%) |
| config_push | 5 | 0 | 0 |
| no_fault | 4 | 0 | 4 (100%) |
| **overall** | 58 | **11 (19.0%)** | **6 (10.3%)** |

**Constraint violations:** classifier 2/58 (3.4%), baseline 0/58. Both are `site_power` labels on incidents rooted at an aggregation node: the congestion incident and one false incident. Both are mislabels that the check flags.

**Confusion (classifier):** 52 on the diagonal. Off it: site_power → cell_outage 1, congestion → site_power 1, no_fault → cell_outage 3, no_fault → site_power 1. The baseline's 11 errors are all real incidents with no matching signature, labeled "nothing wrong" (cell_outage 4, site_power 6, congestion 1). Its 4 `no_fault` are right only because it calls every unmatched incident that.

Read: the classifier fixes every baseline miss on real outages and keeps backhaul and config_push perfect. It labels every false incident a real fault, because tuning switched the "nothing wrong" rule off (DECISIONS 2026-11-30). Congestion is a single incident. 10.3% sits just above the ≤ 10% bar, on optimistic numbers.

## Milestone 2 validation report (2026-11-28)

MLflow run `3180d8e5` (experiment `detector-evaluation`, role `validation-report`; artifacts `report.md`, `champion_fault_outcomes.csv`, `baseline_fault_outcomes.csv`). Validation weeks 2013-12-02 → 2013-12-15 (14 days), **SYNTHETIC faults** (schedule fingerprint 62d292f4, injector seed 20131202), detector seed 20131104, data snapshot 80c52048, champion `detector` v1 (autoencoder study 2d41d0aa), baseline z-score study 6321919a, code `ad1e2a0` + the Step 11 changes. Topology and latency / load / drop KPIs are SYNTHETIC or MODELED. These numbers are **optimistic**: the detectors were tuned on these days; the honest numbers come once, from the test weeks, at Milestone 6. Both detectors are still short of the v1 bars (≥ 90% detected; congestion is the main miss).

| Fault type | Faults | Champion detected | Champion KM delay [CI] | Z-score detected | Z-score KM delay [CI] |
|---|---:|---:|---|---:|---|
| backhaul | 8 | 8 (100%) | 0 [0, n/a] | 7 (87.5%) | 0 [0, n/a] |
| cell_outage | 11 | 10 (90.9%) | 0 [0, n/a] | 10 (90.9%) | 0 [0, n/a] |
| config_push | 9 | 5 (55.6%) | 19 [8, n/a] | 1 (11.1%) | not reached |
| congestion | 12 | 1 (8.3%) | not reached | 2 (16.7%) | not reached [18, n/a] |
| site_power | 17 | 17 (100%) | 0 [0, 0] | 17 (100%) | 0 [0, 0] |
| **overall** | 57 | **41 (71.9%)** | **1 [0, 9]** | 37 (64.9%) | 0 [0, 18] |
| Incidents / false (per day) | | 81 / 4 (0.29) | | 51 / 12 (0.86) | |

Delay: Kaplan-Meier median in 10-min intervals from onset to the first matching alarm, 95% CI, missed faults censored. Incidents use the provisional M2 grouping (M3 replaces it).

## Milestone 3 correlation report (2026-11-29)

MLflow run `a0f7933c` (experiment `detector-evaluation`, role `correlation-report`, tag `grouping` = `correlation/1-5c9250ba`; artifact `report.md`). The champion `detector` v1's alarms on the validation weeks 2013-12-02 → 2013-12-15 (14 days), **SYNTHETIC faults** (schedule fingerprint 62d292f4), data snapshot 80c52048, grouped and ranked by the **untuned** correlator (`correlation.yaml` v1: window 1, settle 6, weights 1/1/1), code `dd15889` + the Step 4 working tree (committed unchanged). 22 s, peak RSS 767 MiB (budget 1,536). Topology and load / latency / drop KPIs are SYNTHETIC or MODELED. **Optimistic**: the detector was tuned on these days and Step 6 will tune the correlator on them; the honest numbers come once, from the test weeks, at Milestone 6 (v1 bar: root #1 in ≥ 80% of multi-cell incidents).

3,942 alarms → 81 incidents (compression 48.67 alarms per incident); 4 false incidents (0.29 per day, the same as the provisional M2 grouping of these alarms: the starting window is its rule).

| Fault type | Incidents | Matched compression | Multi-cell | Root #1 | Root #1-2 | Merges | Faults matched | Splits |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| backhaul | 12 | 266.17 | 12 | 100.0% | 100.0% | 0.0% | 8 | 50.0% |
| cell_outage | 19 | 3.89 | 0 | n/a | n/a | 0.0% | 10 | 80.0% |
| config_push | 8 | 13.50 | 8 | 50.0% | 100.0% | 0.0% | 5 | 40.0% |
| congestion | 3 | 1.33 | 3 | 0.0% | 66.7% | 0.0% | 1 | 100.0% |
| site_power | 35 | 15.83 | 35 | 97.1% | 100.0% | 0.0% | 17 | 64.7% |
| **overall** | 77 | 51.09 | 58 | **86.2%** | 98.3% | 0.0% | 41 | **63.4%** |

Read: the root ranking is strong where a fault takes cells down together (backhaul, site power) and weak for config push (4/8) and congestion (0/3: few, and level-shift sensitive, `DECISIONS.md` 2026-11-29 M3 Step 3). Grouping **splits** most faults (26 of 41 matched faults span 2+ incidents; no merges): the 1-interval window is too tight for faults whose alarms come and go. Step 5 diagnoses the misranks; Step 6 tunes window, settle and weights on these weeks.

**Step 5 diagnosis (2026-11-29):** MLflow run `749265a4` (same inputs and numbers as `a0f7933c`; artifact `misranks.csv`): 8 of the 58 multi-cell incidents misranked: **split 4** (config push on SITE-8, SITE-22), **missed 4** (congestion on SITE-8, site power on SITE-36: cells the detector never alarmed on), merge 0, scoring 0. Cause rules: `DECISIONS.md` 2026-11-29, M3 Step 5.

## Milestone 3 correlator tuning (2026-11-29)

`make tune-correlation`: a fixed grid over window, settle and signature weight on the champion's validation alarms (the same inputs as the Step 4 report; objective root #1 on multi-cell incidents, cap 1.0 false incidents/day, ties to fewer splits then the simpler grouping). Two runs in `detector-evaluation` (role `correlation-tuning`, artifact `grid.md`): **9e6ec630** (window {1, 2, 3, 6}, settle {6, 12}) chose its largest window with splits still falling, so the user had the windows extended once: **f260495b** (window {6, 9, 12, 18}, settle {18, 36}). Signature weight {1, 2} and settle never changed a number. **Validation weeks, SYNTHETIC faults: optimistic** (tuned and reported on the same days; the honest numbers come at M6).

| Window | Incidents | False / day | Multi-cell | Root #1 | Root #1-2 | Merges | Splits | Per-fault root #1 |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | 81 | 0.29 | 58 | 86.2% | 98.3% | 0.0% | 63.4% | 87.1% |
| 2 | 68 | 0.29 | 47 | 85.1% | 97.9% | 0.0% | 46.3% | 87.1% |
| 3 | 66 | 0.29 | 45 | 86.7% | 97.8% | 0.0% | 41.5% | 90.3% |
| **6 (chosen)** | 58 | 0.29 | 38 | **94.7%** | 97.4% | 0.0% | 29.3% | **93.5%** |
| 9 | 55 | 0.29 | 35 | 94.3% | 97.1% | 2.0% | 24.4% | 90.3% |
| 12 | 52 | 0.29 | 34 | 94.1% | 97.1% | 2.1% | 19.5% | 90.3% |
| 18 | 46 | 0.29 | 29 | 86.2% | 89.7% | 9.5% | 12.2% | 74.2% |

Chosen and committed in `correlation.yaml`: **window 6, settle 6, weights 1/1/1** (`correlation/1-5f660d48`): the best root #1 rate both per incident and per fault, no merges; from window 9 unrelated faults start to merge and both rates fall. Settle 6 = the smallest tried (same incidents as 12, 18, 36; shortest streaming state). Confirmation report run **1022c294** with the tuned settings: 3,942 alarms → 58 incidents (compression 67.97), 0.29 false/day; root #1 per type: backhaul 8/8, config push 5/5, site power 23/24, congestion 0/1; 2 misranks left, both *missed* (detector never alarmed on some cells: congestion SITE-8, site power SITE-36), none from grouping or scoring.

## Milestone 3 parity check (2026-11-29)

`make correlate-check ARGS="--day 2013-12-03"` (validation, SYNTHETIC faults, schedule 62d292f4): replay run `correlate-check-2013-12-03-4510f991` (165,888 rows: 6 clean history days + 2013-12-02..03 injected, 8 faults, 9 change events). Streaming correlator `correlation/1-5f660d48` vs `correlation.pipeline.correlate` over the same 1,464 stored alarms, evidence from the data files: **MATCH**, 7 = 7 incidents; IDs, membership, ranked candidates (exact scores) and violations identical. Correlator 172 MiB of 384, 0 OOM. Not a quality number: it proves the streaming path gives the offline numbers above.

## Parity after the config_push signature window (2026-11-30)

`make correlate-check ARGS="--day 2013-12-03"` on the rebuilt correlator `correlation/1-6ac0818d` (evidence lookback 36 intervals): replay run `correlate-check-2013-12-03-227b0904` (165,888 rows, 8 SYNTHETIC faults, 9 change events): **MATCH**, 1,464 alarms, 7 streamed = 7 offline incidents. Correlator 264 MiB of its 384 MiB cap after the run, no OOM, no restart.

## Milestone 4 label parity (2026-11-30)

`make correlate-check ARGS="--day 2013-12-03"` with the streaming correlator labeling (`correlation/1-6ac0818d`, `classifier/4` pinned at start): replay run `correlate-check-2013-12-03-9e138413` (165,888 rows, 8 SYNTHETIC faults, 9 change events, 10 SYNTHETIC field reports): **MATCH**, 1,464 alarms, 7 streamed = 7 offline incidents; labels (category, severity, team, label violations, classifier version), confidences (exact) and report text (4 of 7 incidents with a report) identical. Correlator with the classifier loaded: peak RSS 349 MiB of its 384 MiB cap, anonymous 227 MiB, 0 OOM. Not a quality number: it proves streamed labels equal the offline ones.

## Agent results

| Date | Split | LLM model | Agent config | Questions | Correct % | Hallucinated-entity % | Constraint-violation % | Ruled-out accuracy % | Unverified % | Tokens used |
|---|---|---|---|---|---|---|---|---|---|---|
| 2026-12-29 | validation (mesh set, f76096d0) | gpt-6-luna | prompt step 7; tool-call cap 8 | 75 (20 investigations) | 74.7% (56/75) | 0% (0/20; the run printed 7/20 from a stale check, corrected 2026-12-29) | – | negatives 19/19 | 45.0% (9/20; all at the cap) | 609,774 |
| 2026-12-29 | validation (mesh set, f76096d0) | gpt-6-luna | batched check_signature (A), step 7; cap 8 | 75 (20 investigations) | 82.7% (62/75) | 5.0% (1/20; a sentence in root_node) | – | negatives 18/19 | 5.0% (1/20; the answer check, not the cap) | 502,400 |
| 2026-12-29 | validation (mesh set, f76096d0) | gpt-6-luna | batched check_signature, step 7 removed (ablation; shipped); cap 8 | 75 (20 investigations) | 82.7% (62/75) | 0% (0/20) | – | negatives 17/19 | 0% (0/20) | 447,174 |
| 2026-12-30 | validation (mesh set, f76096d0) | gpt-6-luna | shipped + every fault type checked (not adopted); cap 8 | 75 (20 investigations) | 80.0% (60/75) | 5.0% (1/20; both twins in root_node) | – | negatives 19/19 | 5.0% (1/20; at the cap) | 452,784 |

## Milestone 16 Step 4: incidents stay open until final (validation schedules, 2026-12-31)

`make live-speed`, code 33ec1d9, run **db6940a2**: the same 9 SYNTHETIC validation schedules as Step 3 (566156e5 and seeds 900001-900008; 126 schedule-days), `detector` v2, `correlation/11-0f18ba89`, in memory on a fake clock. An incident is stored at its first alarm and updated until it is final. Every limit was fixed before the change was built.

| | Before (Step 3) | Now | Offline | Abandon if |
|---|---:|---:|---:|---|
| Incidents | 5,138 | 494 | 494 | not as offline on any schedule |
| Not exactly as offline (alarms, ranking, violations, report text) | not counted | **0** | 0 | > 0 |
| False incidents per day | 3.37 | 0.37 | 0.37 | - |
| Single faults with 2+ incidents | 322/335 (96.1%) | 63/335 (18.8%) | 63/335 (18.8%) | - |
| Median delay to an incident, intervals (faults within 2) | 0.1 (337/384) | **0.1 (337/384)** | n/a | > 2 |
| Shown, then withdrawn (merged into another) | n/a | **4/498 (0.8%)** | n/a | > 5% |
| First version ranks the root #1, single faults | 276/335 (82.4%) | 282/335 (84.2%) | 305/335 (91.0%) | - |

- An incident a human acted on never changes: unit tests (also when the human acts during the write, and for its neighbours) and integration tests on Postgres.
- **Fast replays are unchanged:** `make correlate-check` on the real pipeline, MATCH on 2013-12-02 (6 = 6) and 2013-12-06 (21 = 21), labels included.
- **Limits of this measurement:** a fake clock, not a live run of days; labels are not compared at live speed (they are in `make correlate-check`). These are practice schedules, not the final test.
