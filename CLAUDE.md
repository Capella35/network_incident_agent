# CLAUDE.md — context for any LLM working in this repo

## Mission
Network Incident Agent watches a cellular network's telemetry, detects degrading cells, groups the alarm storm into **one incident**, ranks the most likely **root node** in the topology, labels the incident (fault category, severity, owning team), and lets an ops engineer investigate it with an agent that answers using **cited evidence**. A human approves every action.
Purpose: portfolio project for a Forward Deployed Engineer role in telecom (target: a US telecom carrier), framed as a customer engagement. Source: `PROJECT.md`.

## Location
The project lives in `~/Projects/network_incident_agent` (moved 2026-11-14). Keep it out of `~/Desktop` and `~/Documents`: iCloud sync there hides files inside `.venv` and breaks Docker volumes. Start Claude Code from this folder.

## Architecture in brief
Milan traffic replay + fault injector → **Kafka** (`telemetry.raw`) → **Spark Structured Streaming** (windowed features + promoted detector) → Kafka `alarms` → **correlator** (topology rules + graph ranking) → incident + root node → **XGBoost** classifier → **PostgreSQL** → **Grafana** (KPIs, health), **Streamlit** console (human approve/correct/close), **ops agent** (Groq API, read-only tools). **MLflow** tracks every model run, holds the registry, and runs the promotion gate. Everything starts with `docker compose up`. Full diagram and component table: `specs/00-overview.md`.

## Status and commands
Milestone 1 done (2026-11-19 → 2026-11-22); Milestone 2 done (2026-11-23 → 2026-11-28; `specs/milestones/milestone-2.md`). Milestone 3 done (2026-11-28 → 2026-11-29; `specs/milestones/milestone-3.md`). Milestone 4 done (2026-11-29 → 2026-12-06; `specs/milestones/milestone-4.md`). Milestone 5 done (2026-12-06; `specs/milestones/milestone-5.md`; Step D on its branch until merged). Milestone 6 next. Python 3.11, managed with `uv`; exact versions pinned in `uv.lock` (never edit it by hand; use `uv add`).

| Task | Command |
|---|---|
| First-time setup (venv + git hooks) | `make setup` |
| Lint + format check | `make lint` (`make format` to fix) |
| Type check (mypy strict) | `make typecheck` |
| Unit tests + coverage | `make test` |
| Everything CI runs | `make check` — run before every commit |
| Verify + process Milan files in `data/raw/`, then build the topology | `make data` (`ARGS="--date 2013-11-01 --delete-raw"`, `--force`) |
| Rebuild only the synthetic topology | `make topology` |
| Fit modeled cell capacity on training days | `make calibrate` |
| Write a split's SYNTHETIC fault schedule (ground truth, read only by `src/evaluation/`) | `make inject ARGS="--split validation"` |
| Fit the detection reference on training weeks: seasonal KPI baseline (cell, weekday, hour) + MODELED latency-vs-load curve; refit after `make calibrate` or a `features.yaml` change | `make baseline` |
| Compute a split's detection features and report time + memory | `make features ARGS="--split validation --inject"` |
| Train each detector candidate on training weeks, score a validation day, log to MLflow (stack running) | `make candidates` (`ARGS="--score-day 2013-12-02"`) |
| Tune each detector with Optuna on validation weeks (≤ 1 false incident/day), log studies + best model + comparison table to MLflow (stack running) | `make train` (`python -m models.tune --compare` for the table only) |
| Union of the latest tuned detectors vs each alone on validation weeks (ablation, MLflow; stack running) | `make union` |
| Why faults are missed: per-fault diagnosis of the latest tuned detectors (MLflow; stack running) | `make diagnose` |
| Promotion gate on validation weeks: register the named candidate as `detector@champion` if ≤ 1 false incident/day and more faults than the incumbent (exit 2 = refused; stack running) | `make promote ARGS="--candidate autoencoder"` |
| Move `champion` back to the version it replaced (logged; stack running) | `make rollback` |
| Does a signal separate a fault type from normal busy rows? Validation weeks, SYNTHETIC faults, with fault-free control windows; Markdown to stdout | `make separation ARGS="--fault-type congestion"` |
| Step 5 check: untuned z-score at a fixed threshold vs the SYNTHETIC ground truth (Markdown + MLflow, stack running) | `make evaluate ARGS="--threshold 4 [--start 2013-12-02 --end 2013-12-15]"` |
| Milestone 3 Step 6: grid over the correlator's window / settle / signature weight on validation weeks (Rule 7), point + time budget (R4), one MLflow run; `correlation.yaml` is changed by hand with the reason | `make tune-correlation` |
| Milestone 4 Step 3: a split's labeled incidents (champion → correlator → features + SYNTHETIC fault type; `no_fault` for a false incident): class counts and report presence; never the test weeks (stack running) | `make labels ARGS="--split train"` (or `validation`) |
| Milestone 4 Step 4: tune the fault classifier (XGBoost; `no_fault` by a signature-match rule) on validation weeks with Optuna, score the signature-only baseline, register `classifier@champion` if it mislabels fewer than the baseline and the champion (exit 2 = refused; MLflow `classifier-tuning`; stack running) | `make classify` |
| **Milestone 4 classification report:** `classifier@champion` (from the registry, refused if scored on other data or its gate counted otherwise) vs the signature-only baseline on the validation weeks' incidents: mislabels overall + per true category, constraint-violation rate, confusion matrices; one MLflow run in `detector-evaluation` (`report.md`, `incidents.csv`; stack running) | `make classification-report` |
| Milestone 5 Step D: freeze the agent eval set from a replay run's stored incidents + the SYNTHETIC ground truth (`evals/cases/agent/validation.jsonl`; never overwrites; validation days only; stack running) | `make agent-questions ARGS="--run <replay run>"` |
| **Milestone 6 final evaluation:** every Definition of done bar on a split in one pass (champion + z-score baseline → correlator → classifier + signature baseline, the agent's bar aside), one MLflow run in `final-evaluation` (`report.md`, outcome / misrank / incident CSVs). The test weeks only with `--final-eval`, from a clean commit, once (a rerun needs `--rerun "<reason>"` and a DECISIONS entry; exit 2 = refused); stack running | `make final-eval ARGS="--split validation"` |
| **Milestone 5 agent eval:** run the frozen set once on the configured model, fallback off, graded in code (score vs the ≥ 80% bar, unverified and hallucinated-entity rates); runs stored as `agent-eval` (never shown as console drafts); one MLflow run in `detector-evaluation`. Calls the LLM: never in CI (C7); `AGENT_ENABLED` + `LLM_API_KEY` set | `make agent-eval` |
| **Milestone 3 correlation report:** the champion's validation alarms → correlator incidents + root ranking vs the SYNTHETIC ground truth (root #1 on multi-cell incidents, compression, false incidents/day, merges, splits, per fault type); one MLflow run in `detector-evaluation` (stack running) | `make correlation-report` |
| **Milestone 2 validation report:** the registered champion vs the latest tuned z-score study on the validation weeks, overall and per fault type; one MLflow run in `detector-evaluation` (stack running) | `make validation-report` |
| Start / stop the local stack (Kafka, Postgres, MLflow, Grafana); needs `.env` | `make up` / `make down` (`make ps`, `make logs`) |
| Load the synthetic topology into Postgres | `make db-topology` |
| Create missing DB roles and set their passwords (`infra/db/000_roles.sh`), then apply schema changes after `001_init.sql` to the running database (idempotent) | `make db-migrate` |
| Integration tests against the running stack (not in CI) | `make test-integration` |
| One-off Spark smoke job in the detector image | `make spark-smoke` |
| Start / stop the Spark detector job on `detector@champion` (Spark profile; Kafka `telemetry.raw` → alarms to Kafka `alarms` + Postgres; stack running) | `make detect` / `make detect-stop` |
| Start / stop the incident console on `127.0.0.1:8501` (Streamlit, console profile, 512 MiB cap; pages read Postgres as `readonly`, only an action opens a `console_writer` connection; a logged-in operator reviews a run's incidents per correlator version and takes the `lifecycle.yaml` actions, each audited; stack running) | `make console` / `make console-stop` |
| Milestone 4 Step 7: export human corrections (`human_correction`, as `readonly`) as labeled data for a REVIEWED retrain (never automatic): one Parquet row per corrected incident with its provenance, round-trip checked; the last export stays if the check fails (stack running) | `make corrections` (`ARGS="--out <file.parquet>"`; default `data/corrections/corrections.parquet`) |
| Print a `CONSOLE_OPERATORS` entry for a console operator (prompts for the password twice; the user pastes it into the env file, then restarts the console) | `make console-user ARGS="<name>"` |
| Start / stop the streaming correlator (Kafka `alarms` → Postgres `incidents` / `incident_alarms`; writes an incident once final, labeled by the `classifier@champion` pinned at start (none: unlabeled) with its field reports' text; needs `make detect` and `make sink`; state rebuilt from Postgres on start) | `make correlate` / `make correlate-stop` |
| Remove the detector job and its checkpoint (needed after a promotion or a state-layout change: the checkpoint is pinned to both; the job then re-scores the whole topic, ~18 min for ~1.26M rows on 2026-11-28) | `make detect-reset` |
| Milestone 2 Definition of done: replay a validation day, streamed alarms == offline scoring with the detector version the job pinned (IDs, exact scores, report); in the detector image; `make detect` running; stores the day's totals in `detection_reports` for Grafana | `make detect-check ARGS="--day 2013-12-03"` |
| **Milestone 3 Definition of done:** replay a validation day with its history, wait for the detector and the correlator to finish the run, then compare the streamed incidents with the offline correlation of the same stored alarms (evidence and field reports from the data files): IDs, membership, ranked candidates with exact scores, violations, report text, and labels with exact confidences (M4 Step 5); checks the running correlator's version; in the detector image; `make detect`, `make correlate` and `make sink` running | `make correlate-check ARGS="--day 2013-12-03"` |
| Remove caches and logs; with the stack up also MLflow runs beyond `models/retention.yaml` (registered and `evals/results-log.md`-cited runs kept; then `mlflow gc`, permanent) and, if the detector is stopped, its checkpoint and local champion copies | `make clean` (`make clean-plan` lists the runs first) |
| Replay processed days into Kafka `telemetry.raw` (stack running); `--inject` adds the days' split's SYNTHETIC faults and logs their change events | `make replay ARGS="--start 2013-11-04 [--end …] [--speed 0] [--run-id …] [--inject]"` |
| Kafka `telemetry.raw` → Postgres `telemetry_raw` (runs until Ctrl-C) | `make sink` (`ARGS="--idle-exit 10"` to stop when drained) |
| Regenerate Grafana dashboards (network KPIs, detection, detector health, correlation, classification and human actions) and the dead-detector / dead-correlator alert rules from `kpis.yaml` / `common/grafana.yaml` (never edit the JSON/YAML by hand; restart Grafana for a changed rule) | `make dashboards` |
| Milestone 1 Definition of done: replay twice, compare Kafka key order + Postgres rows | `make replay-check ARGS="--start 2013-11-04 --end 2013-11-10"` |

Host ports, all on `127.0.0.1`: Postgres 5433 (5432 is often taken by a local Postgres), MLflow 5001, Grafana 3000 (user `admin`), Kafka 9092, console 8501 (`make console`).

The ops agent drafts from the console (`AGENT_ENABLED=true` + `LLM_PROVIDER` / `LLM_MODEL` / `LLM_API_KEY` in the env file: OpenAI `gpt-6-luna` on prepaid credit, or Groq's free tier); the frozen eval set runs with `make agent-eval` (85.7% on validation, 2026-12-06). The classifier is tuned offline (`make classify`) and labels incidents in the streaming correlator; the console (`make console`) is built. Don't claim the rest works until it exists. **macOS:** xgboost needs `brew install libomp` (Linux and CI install `xgboost-cpu`).

**Laptop limit:** memory is tight. Keep containers memory-capped; Spark runs only under its Compose profile.

## Subagents
Set the model explicitly. Read-only exploration, summaries, and simple mechanical edits: `haiku` (pass `model: "haiku"` when spawning `Explore` or `general-purpose` for them). Design, debugging, and review: `sonnet` or `opus` (`eval-failure-reviewer` is `sonnet`; `/simplify` and `/code-review` keep their own models). A new agent in `.claude/agents/` declares `model:` in its frontmatter.

## Code conventions
- `src/` layout, one package per component (`common`, `producer`, …); add each new package to `[tool.hatch.build.targets.wheel]` and `[tool.mypy] packages` in `pyproject.toml`.
- Entity, KPI, team, fault, and state names come from `common.domain.load_domain()`; never string literals elsewhere. Build entity IDs with `domain.entity(<type>).make_id(...)`, never by string formatting.
- Every new behavior ships with a test in `tests/<package>/`. Tests that need Docker are marked `@pytest.mark.integration`.
- Tests use small hand-written fixtures, never Milan data files.
- Anything that fits or tunes on data must go through `common.splits` (`splits.require(day, Split.TRAIN)` or `VALIDATION`); never read test days outside the final evaluation.

## Code quality (no AI slop)
- **Search before you write.** Reuse what exists: `common.kafka` (Kafka settings, `Producer` protocol), `common.db` (Postgres roles, `insert_into`), `common.alarms` (alarm message, `alarm_id`), `common.telemetry` (message schema, `INTERVAL`, `LOCAL_TZ`, `local_day_start`, `add_real_kpis`), `producer.data_prep.processed_days` (a split's processed days), `producer.replay.telemetry_for` (telemetry for a day range, optionally fault-injected: the one path for replay and offline code), `producer.topology.Index` (topology lookups; `aggregation_node`, `ancestors`), `common.changes.ChangeEvent` (the change log's one type), `common.reports` (`FieldReport`, the SYNTHETIC trouble ticket; `reports_for`: an incident's reports by site and time), `streaming.features.log_ratio` (a KPI against its seasonal baseline), `tests/factories.py` (test messages and alarms; `telemetry_frame` for `telemetry_for`-shaped rows, `noisy_rows`, `zscore_scorer`, `DB_DIR`, `check_report`), `common.grafana` (`_sql_panel` / `_target` / `query_var` for any new generated panel or alert rule), `streaming.features` (detection features; imports only `common`), `streaming.offline.features_for` (features for consecutive days with their history: the one offline path), `streaming.scoring` (per-cell streaming state and scoring, no Spark; `Scorer.of` / `Scorer.alarms`), `streaming.offline.history_days` / `split_history`, `common.kafka.end_offsets`, `models.tracking.load_champion` / `load_version` (from a local copy, `cache=`), `streaming.job.pinned_version` (the detector version a checkpoint is pinned to), `models.detectors` (candidates, `alarms`), `models.tracking.start_run` (MLflow run by experiment ID), `models.tracking.code_version`, `models.cli.RUN_ERRORS` (CLI one-line errors), `common.process.check_budget` (memory budget, R1), `data_prep.snapshot` (data ID for a run), `detectors.training_rows`, `evaluation.report.gaps`, `evaluation.report.score` (alarms → detection metrics; the only way to score against the ground truth), `milan.window` (UTC span of local days), `common.domain.loader.read_config` (versioned YAML config → model), `evaluation.report.comparison_table` / `outcomes_csv`, `models.tune.score_tuned` (score any tuned alarm rule on the validation frame), `evaluation.validation_report.champion_scored` (the champion's validation alarms), `correlation.pipeline.correlate` (alarms → ranked incidents: every caller), `streaming.scoring.stamp` (alarm rows → message columns), `streaming.features.Spec.matches`, `tests/fakes.py` (fake Kafka message and producer, fake clock), `tests/integration/conftest.py` (throwaway topics, producer, writer connection, read-back), `models.tracking.register` / `log_pyfunc` (register + alias any model; log a pyfunc with its code), `models.tune.optimize` (a budgeted, seeded Optuna study, R1/R4), `models.cli.Verdict` / `REFUSED`, `classification.columns` (feature and label column names, light to import), `classification.label.label` (ranked incidents → report text + labels: the one labeling path, streaming and parity), `common.alarms.model_version` / `parse_model_version` (`detector/1`, `classifier/4`), `models.tracking.load_python_model` (any registered pyfunc by version, from the local copy), `evaluation.labels.mislabels` (predicted categories vs the ground truth: the only mislabel scoring), `tests/classification/conftest.py` (`row` / `frame` / `training`: hand-written feature rows), `console.actions.act` (the one write path for human actions: lifecycle check, status + human fields + audit row in one transaction), `correlation.evidence.telemetry_rows` (an incident window's `telemetry_raw` rows), `models.tracking.detector_spec` (a detector version's feature spec), `common.domain` `Lifecycle.actions_from` / `correcting` / `Domain.topology_type_of`, `tests/console/conftest.py` (`FakeConn`: a `console_writer` connection), `common.db.dict_rows` (a query's rows as dicts), `common.domain.loader.validation_reasons` (a pydantic error on one line), `agent.service.investigate_and_store` (one stored, logged agent run: console and eval), `evaluation.labels.correlated` / `incident_frame` / `Scoring` (a champion's alarms → correlated incidents → labeled feature rows: labels and the final evaluation), `evaluation.classification_report.scored` / `require_current` / `classifier_champion`, `tests/evaluation/conftest.py` (`labeled_incidents`, `labeler_output`), `agent.tools.signature_checks` / `known_nodes` / `parents`, `evaluation.metrics.matched_faults` / `graded_fault` (an incident's SYNTHETIC fault), `tests/agent/conftest.py` (`FakeDb`, `FakeWriter`, `ScriptedProvider`, `AGENT_ON`), `tests/console/test_human_gate.py` (`grants`: the schema files' GRANTs; `writes_outside_actions`). Never copy a block into a second file; move it to `common/` or a shared test helper instead.
- **Smallest change that meets the step's "Done when".** No speculative options, layers, or abstractions for later milestones; add them when a step needs them.
- **No dead code:** no commented-out code, unused parameters, `if False`, or leftover debug output.
- **Comments say why, not what.** Docstrings state the contract (inputs, outputs, what is SYNTHETIC/MODELED); the code says the rest.
- **Many options = keyword-only.** At most 5 positional and 7 total parameters (ruff enforces); group related settings into a small frozen dataclass (e.g. `sink.LoopSettings`).
- **Verify library APIs against the installed version** (type stubs, `mypy`), not from memory.
- Enforced by ruff (complexity ≤ 10, no commented-out code, refactor rules), mypy strict, and a **coverage floor of 85%** (`make test` fails below it). Review the diff before verifying it (`/simplify`, then `/code-review` medium, once per milestone in its last step, since 2026-12-06).

## Common mistakes to avoid
- Using ground-truth fault labels outside `src/evaluation/` (Rule 6), or reading test-week data while tuning (Rule 7).
- Letting the fault injector import fault signatures (Rule 15).
- Adding an agent tool that writes, or that accepts SQL or free-form queries (Rules 4, 13).
- Binding a port to `0.0.0.0`, using `latest` image tags, or a default password (Rule 12, S5).
- Writing anything under `data/` except via the data scripts; reading or editing `.env`.
- Putting env values, file paths, or raw config into an LLM prompt (Rule 11).

## Non-negotiable rules
1. **Built from scratch.** No third-party project is adopted, forked, or copied; others are architecture reading only. Maintained libraries as dependencies are fine.
2. **Local only.** No public hosting or public live demo. Demos are local runs, screen-shares, and a recorded video. (The source repo itself is public on GitHub: code and docs only, never data or secrets.)
3. **Data comes only from its canonical source and is never committed.** Milan files are downloaded manually in the browser (guestbook needs an email; no script sends it), then verified and processed by script. File hashes go in the manifest. Never run code from a dataset repository; download data files only.
4. **Human gate.** The ops agent can read and draft, but it can **never** close, escalate, or re-route an incident. This is enforced in code (not exposed as tools; console action endpoints require a human user) and covered by a test, not just a prompt.
5. **Quality bars are fixed in advance** (`specs/00-overview.md` → Definition of done; measured per `specs/09-evals.md`). Changing one requires a recorded reason next to it and in `DECISIONS.md`.
6. **Incidents open only from detector output, never from ground truth.** The ground-truth fault log is for evaluation only.
7. **Test weeks are touched once**, for the final numbers. Tuning uses validation weeks only.
8. **Secrets live in `.env` only**, never committed. `.env.example` holds fake placeholders.
9. **Be honest about synthetic parts.** Topology, derived KPIs, faults, and reports are synthetic or modeled, and are labeled that way everywhere.
10. **Cost caps.** No open-ended billing on the LLM account: Groq's free tier with no payment method, or OpenAI prepaid credit with auto-recharge off (amended 2026-12-06, `DECISIONS.md`); agent off by default; hard per-run call/token cap and max tool calls per question; every LLM call logged. No cloud resources in v1.
11. **Only aggregated, synthetic, or modeled data goes to the LLM.** Never secrets, env values, file paths, or raw config.
12. **Local services stay local.** All ports bound to `127.0.0.1`; no default passwords; secret scanning before every commit.
13. **Agent tools are read-only and parameterized.** The model never writes SQL; free text (e.g., incident reports) is passed as data, not instructions; citations are verified in code.
14. **No carrier branding or affiliation claims.** No carrier name or logo in the product, demo, or repo; no confidential employer material.
15. **One domain model.** Entity names, KPI names/units, fault types, and incident states come from `src/common/domain/` (`specs/01-domain-model.md`); never hard-code them elsewhere. The fault injector must not use the fault signatures.

Full list with enforcement points and per-milestone checklist: `specs/08-guardrails.md`.

## Where things are
| File | What it holds |
|---|---|
| `PROJECT.md` | Charter: goals, stack, milestones overview, decision log |
| `README.md` | Technical design |
| `DECISIONS.md` | Decided and open decisions |
| `specs/HANDOFF.md` | Current state and next step. **Read first in every session, update last.** |
| `BUILD_LOG.md` | Session-by-session build journal |
| `specs/` | **What done means, read in order.** `00-overview` (read first: pipeline, components, Definition of done), `01-domain-model`, `02-telemetry` (data sources, licenses, `telemetry.raw` message), `03-detection`, `04-correlation` (+ incident record), `05-classification`, `06-ops-agent`, `07-human-gate`, `08-guardrails`, `09-evals`; `milestones/` (one file per milestone, each step with its "Done when"). Read the spec for the part you are building. |
| `evals/` | `cases/` (recorded cases with known answers) and `results-log.md` (measured numbers); the plan is `specs/09-evals.md` |
| `data/` | Downloaded data (git-ignored) + manifest |
| `prompts/` | Pointer to `.claude/skills/` (reusable procedures live there) |
| `.claude/` | Claude Code config for *building* the repo (not the ops agent): `settings.json` (deny rules + hook wiring), `hooks/guard.py` (blocks `.env` access, writes under `data/`/`uv.lock`/`.git`, force-push, `--no-verify`, email over network, non-local `docker -p`), `skills/` (`milestone-step`, `new-package`), `agents/` (`eval-failure-reviewer`: diagnoses failed eval cases, read-only). Only the user edits `settings.json` and `hooks/`. |
| `src/` | Application code, one folder per component (+ `common/`) |
| `infra/`, `tests/` | Compose/Grafana/DB schema; tests incl. the human-gate test and `tests/claude_hooks/` |
