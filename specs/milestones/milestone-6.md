# Milestone 6 — Hardening + delivery

**Goal:** CI, drift and false-alarm dashboards, final test-week evaluation, README with results and known limits, demo video, and a write-up structured as a customer engagement. This is the v1 finish line.

**Done when:** every Definition of done bar (`specs/00-overview.md`) is measured **once** on the test weeks (2013-12-16 → 2014-01-01, 17 days) and recorded in `evals/results-log.md`, met or not, each number traceable in MLflow to its data snapshot, config, seed, model version and code commit. `make demo` reproduces the demo from a fresh clone after the manual data download. The README holds the results, the z-score comparison table, the known limits (every SYNTHETIC or MODELED part labeled) and the license list. The engagement write-up and screenshots are in the repo *(the demo video dropped from the repo 2026-12-07, the user; `DECISIONS.md`)*. Guardrails C8, C9, L1–L4 pass, and the rest are re-walked, recorded in `BUILD_LOG.md`.

**Guardrails due** (`specs/08-guardrails.md`): C8, C9, L1–L4; re-check all items, record the result in `BUILD_LOG.md`.

**Specs:** `specs/00-overview.md` (Definition of done), `specs/09-evals.md` (splits, matching, test weeks), `specs/02-telemetry.md` (data download, licenses), `specs/08-guardrails.md`.

## Detailed plan

*Status: confirmed by the user 2026-12-06. Cut plan (the user, 2026-12-06: finish soon); ~8–10 h of build plus the user's download and video.* One commit per step. **`/simplify` and `/code-review` medium run once, in Step C, over the milestone's code diff, before the test weeks are touched** (Rule 7: test numbers are taken once, from reviewed code, so the review cannot come after them).

### Facts checked before the plan (2026-12-06)
- Test weeks: `common.splits` → 2013-12-16 → 2014-01-01 (17 days). None downloaded: processed days end at 2013-12-15. Disk: ~775 GB free; the processed traffic is 31 MB for 45 days.
- Guards already exist: the injector's test seed (20131216) and `replay --final-eval`; the field-report generator has its own test template family (`reports_config.yaml`), so the classifier is tested on wording it never saw.
- The reports (`validation-report`, `correlation-report`, `classification-report`, `agent-eval`) run on validation weeks only; `correlate-check` has no `--final-eval`.
- The test weeks hold Christmas and New Year: holiday traffic is the known source of false alarms (open since M2), so the ≤ 1 false incident/day bar is at risk. It is reported as measured.

### Decisions (confirmed by the user, 2026-12-06)
| Item | Proposed | Alternative | Why |
|---|---|---|---|
| Test-week faults | **Same types and magnitude ranges, test seed** (new days, cells, timings, magnitudes). `09-evals.md` says "parameters disjoint from training": recorded as not done for magnitudes, with the reason (Rule 5). | Test-only magnitude ranges outside training's | Measures what the bars were set for; out-of-range faults can be trivially easy or undetectable, and the numbers would be hard to read |
| One-command demo | **Build `make demo`** (the v1 bar) | Drop the bar with a recorded reason | ~1 h: it chains targets that exist |
| Agent test-week incidents | **The first 2 test days (2013-12-16, 12-17)**, streamed through detector, sink and correlator; chosen by rule before any test data is seen | First test day only | 3–5 faults a day: 2 days should give the 6–8 incidents the set needs |
| Agent grader fix | **Fixed before the test set is frozen:** `change_before` counts only change events cited as before onset (2 false misses in run f039bfad) | Keep the validation grader | A new set version is the moment Rule 5 allows; the validation runs stay as recorded |
| Agent model | `gpt-6-luna` on OpenAI (chosen by the validation eval, DECISIONS 2026-12-06), fallback off | — | One model measured (C7) |

### Step 0 — Test-week data (the user, ~30 min) — *done 2026-12-06*
- Download the 17 Milan daily files for 2013-12-16 → 2014-01-01 from Harvard Dataverse in the browser (the guestbook needs an email: never scripted, Rule 3), into `data/raw/`.
- Claude runs `make data` for those dates: hashes into the manifest, processed, raw files deleted (`--delete-raw`). **Only file checks and processing; no test-week number is looked at** (Rule 7).
- **Done when:** the 17 test days are processed and in the manifest; nothing else read them.

### Step 1 — Final-evaluation harness, built on validation (~3 h) — *done 2026-12-06*
- `make final-eval` (`src/evaluation/final_eval.py`): one command that scores the whole pipeline on a split and writes one MLflow run in a new experiment `final-evaluation`:
  - detection: the champion detector `detector@champion`, from the registry, on the split with its SYNTHETIC faults (the same scoring as `validation-report`): detection %, Kaplan–Meier median delay with CI, false incidents/day, days measured, per fault type; the z-score baseline beside it;
  - correlation: root #1 on multi-cell incidents, compression ratio, merges/splits (as `correlation-report`);
  - classification: `classifier@champion` on the split's incidents and its own report templates, mislabels overall and per category vs the signature baseline (as `classification-report`);
  - every bar next to its number, met or not; provenance tags (data snapshot, fault-schedule fingerprint, seeds, model versions, code commit).
- The existing reports get a split parameter instead of a copy (`validation_report`, `correlation_report`, `classification_report` reuse; one path per metric).
- **Test-week guard:** `--split test` needs `--final-eval`, a clean git tree (no `+dirty` code version), and refuses if `final-evaluation` already holds a test run (exit 2), unless `--rerun "<reason>"`, which is logged as a tag and must be recorded in DECISIONS.
- **Done when:** `make final-eval ARGS="--split validation"` reproduces the recorded validation numbers (champion 41/57 at 0.29/day; root #1 94.7%; classifier 6/58), the guards are tested (test refused without the flag, on a dirty tree, and a second time), `make check` passes.

### Step 2 — `make demo` and the agent's test-week path (~2 h) — *done 2026-12-07*
- `make demo`: from a fresh clone with the data processed and the env file set: stack up, `db-migrate`, `db-topology`, `dashboards`, `detect`, `sink`, `correlate`, `console`, then a fault-injected validation day replayed (`replay --inject`), with the console and Grafana URLs printed at the end. Idempotent; each stage waits on the last.
- `correlate-check --final-eval` (passed through to the replay); `agent-questions --split test` (test days need `--final-eval`); the `change_before` grader fix with tests.
- **Done when:** `make demo` brings a stopped stack to a working console with incidents (run once by Claude, timed); the new flags are tested; `make check` passes.

### Step 3 — Review, then the test weeks, once (~2 h + run time) — *done 2026-12-07*
- **Review first:** `/simplify` and `/code-review` medium over the milestone's code diff; fixes re-verified with `make check` and `make test-integration`; committed, so the test run comes from a clean tree.
- Then, once each, from that commit:
  1. `make inject ARGS="--split test --final-eval"` (the test fault schedule);
  2. `make final-eval ARGS="--split test --final-eval"`;
  3. `make correlate-check ARGS="--day 2013-12-16 --final-eval"`, then `--day 2013-12-17` (stores the test incidents);
  4. `make agent-questions ARGS="--split test --run …"` (the test set, frozen), then `make agent-eval` on it.
- Every number goes into `evals/results-log.md` with its MLflow run, next to its bar, met or not. Nothing is tuned afterwards (Rule 7).
- **Done when:** each run is recorded once; no rerun without a recorded reason.

### Step 4 — README, write-up, screenshots, guardrails (~2 h) — *done 2026-12-07*
- README: a Results section (test-week numbers vs bars, the validation numbers beside them, the z-score comparison table), **Known limits** (SYNTHETIC topology, faults, field reports and change events; MODELED latency/load/drop KPIs; holiday traffic; congestion misses; the validation-tuned parts), **Licenses** (Milan data ODbL-1.0 and its attribution; dependencies' licenses, L4), the `make demo` quick start.
- `docs/write-up.md`: the engagement write-up (problem → scope → trade-offs → results → limits → next steps), no carrier name or employer material (L1–L3).
- `docs/screenshots/`: console (incident, evidence, agent draft), Grafana (KPIs, detection, correlation, classification + agent), MLflow (the final-evaluation run), taken by Claude with a browser on the local stack.
- Guardrails: C8, C9, L1–L4 checked; every other item re-walked; results in `BUILD_LOG.md`.
- **Done when:** the README and write-up are complete and reviewed by the user; screenshots are in the repo; the guardrail walk is recorded.

### Step 5 — Demo video (the user)
- Recorded by the user from a local run (Rule 2), using `make demo`; a short script from Claude (what to show, in what order, ~5 min), given in chat 2026-12-07. **Changed 2026-12-07 (the user): no video or video link goes on GitHub for now** (`DECISIONS.md`).
- **Done when:** the handoff marks v1 done. — *done 2026-12-07*

### Known risks
- **Holiday false alarms:** Christmas and New Year traffic may push false incidents/day over 1. Reported as measured; no tuning on test weeks.
- **Congestion** stays the main detection miss (1/12 on validation).
- **Too few test incidents for the agent** on 2 days: then a third test day is streamed (rule fixed now: the next day in order), not a re-pick.
- **Memory:** `final-eval` scores 17 days plus history in one process; the R1 budget (`common.process.check_budget`) applies, and days are scored in chunks if it does not fit.

### Out of scope (cut, the user 2026-12-06)
- New drift and false-alarm dashboards beyond the existing ones (CI already exists).
- Stretch milestones 7–9.
- Any tuning, retraining or threshold change after the test weeks are scored.

## Status

Plan confirmed 2026-12-06. **Step 0 done:** the 17 test days downloaded by the user, MD5-checked against the published values and processed (20,736 rows a day, no gaps), raw files deleted, topology unchanged; no test number looked at. **Step 1 done:** `make final-eval` (`evaluation.final_eval`, MLflow `final-evaluation`); on validation (run c23ec5d2) it reproduces the recorded reports exactly (41/57 at 0.29/day, z-score 37/57; 3,941 alarms → 58 incidents, root #1 36/38 = 94.7%; 6/58 mislabeled); peak 973 MiB. **Step 2 done 2026-12-07:** `make demo` from a stopped stack to a working console in 182 s (parity MATCH, 7 = 7 incidents of 1,464 alarms, `classifier/4`; 165,888 telemetry rows sunk; console HTTP 200); `correlate-check --final-eval`, `agent-questions --split test --final-eval` (several runs), `agent-eval --final-eval` (split from the set), the `change_before` grader leaves out `after_onset_ids` (validation set graded as recorded). **Step 3 review done 2026-12-07:** `/simplify` + `/code-review` medium over the M6 diff; the once-guard now opens its MLflow run before the test weeks are read and covers `agent-eval`; the test-week question set takes each day once; validation rerun 3fa4ebc3 reproduces every recorded number. **Test weeks scored once 2026-12-07** (results in `evals/results-log.md`): final-eval run 427c9f77 (commit bcad894): detected 61/73 (83.6%, bar not met), delay 1 (met), 1.59 false incidents/day (not met), root #1 94.0% (met), mislabels 34/96 (35.4%, not met); correlate-check 12-16 and 12-17 MATCH; agent 23/25 = 92.0% (met, run cd7938d7, commit 171324c). One fix between them: history-day incidents skipped in the test question set (DECISIONS 2026-12-07). **Step 4 built 2026-12-07** on `m6/step-4-write-up`: README (results, quick start, known limits, licenses, screenshots), `docs/write-up.md`, 8 screenshots in `docs/screenshots/`, guardrail walk in `BUILD_LOG.md` (C8, C9, L1–L4 pass; every other item re-walked); merged as PR #48 (`8c45b63`) after the user's review; repo license MIT. **Step 5 closed 2026-12-07 without a video in the repo (the user's choice). Milestone 6 done; v1 done.**
