# Commands

Every `make` target, what it does, and its cautions. `CLAUDE.md` keeps only the everyday ones; `make help` lists targets. Add a row here when a target starts working.

| Task | Command |
|---|---|
| First-time setup (venv + git hooks) | `make setup` |
| Lint + format check | `make lint` (`make format` to fix) |
| Type check (mypy strict) | `make typecheck` |
| Unit tests + coverage | `make test` |
| Everything CI runs | `make check` — run before every commit |
| **Milestone 6 demo, one command:** stack up → migrations, topology, dashboards → detector, correlator, console → a fault-injected validation day (2013-12-03) replayed by the parity check with the sink beside it → console, Grafana and MLflow URLs (~3 min). Needs the processed data, the env file and the champions in MLflow (it trains nothing); safe to rerun (each run is a new replay) | `make demo` |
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
| Milestone 5 Step D: freeze the agent eval set from a replay run's stored incidents + the SYNTHETIC ground truth (`evals/cases/agent/validation.jsonl`; never overwrites; validation days only; stack running). M6: the test-week set from several runs (in day order: each day's incidents from the first run that has it), `evals/cases/agent/test.jsonl`, only with `--final-eval` (exit 2 = refused) | `make agent-questions ARGS="--run <replay run>"` (`ARGS="--split test --final-eval --run <r1> <r2>"`) |
| **Milestone 6 final evaluation:** every Definition of done bar on a split in one pass (champion + z-score baseline → correlator → classifier + signature baseline, the agent's bar aside), one MLflow run in `final-evaluation` (`report.md`, outcome / misrank / incident CSVs). The test weeks only with `--final-eval`, from a clean commit, once (a rerun needs `--rerun "<reason>"` and a DECISIONS entry; exit 2 = refused); stack running | `make final-eval ARGS="--split validation"` |
| **Milestone 5 agent eval:** run the frozen set once on the configured model, graded in code (score vs the ≥ 80% bar, unverified and hallucinated-entity rates); runs stored as `agent-eval` (never shown as console drafts); one MLflow run in `detector-evaluation`. Calls the LLM: never in CI (C7); `AGENT_ENABLED` + `LLM_API_KEY` set. A test-week set only with `--final-eval`, from a clean commit, once (a rerun needs `--rerun "<reason>"` and a DECISIONS entry; exit 2 = refused) | `make agent-eval` (`ARGS="--cases evals/cases/agent/test.jsonl --final-eval"`) |
| **Milestone 3 correlation report:** the champion's validation alarms → correlator incidents + root ranking vs the SYNTHETIC ground truth (root #1 on multi-cell incidents, compression, false incidents/day, merges, splits, per fault type); one MLflow run in `detector-evaluation` (stack running) | `make correlation-report` |
| **Milestone 2 validation report:** the registered champion vs the latest tuned z-score study on the validation weeks, overall and per fault type; one MLflow run in `detector-evaluation` (stack running) | `make validation-report` |
| Start / stop the local stack (Kafka, Postgres, MLflow, Grafana); needs `.env` | `make up` / `make down` (`make ps`, `make logs`) |
| Load the synthetic topology into Postgres | `make db-topology` |
| Create missing DB roles and set their passwords (`infra/db/000_roles.sh`), then apply schema changes after `001_init.sql` to the running database (idempotent) | `make db-migrate` |
| Integration tests against the running stack (not in CI) | `make test-integration` |
| One-off Spark smoke job in the detector image | `make spark-smoke` |
| Start / stop the Spark detector job on `detector@champion` (Spark profile; Kafka `telemetry.raw` → alarms to Kafka `alarms` + Postgres; stack running) | `make detect` / `make detect-stop` |
| Start / stop the incident console on `127.0.0.1:8501` (Streamlit, console profile, 512 MiB cap; pages read Postgres as `readonly`, only an action opens a `console_writer` connection; a logged-in operator reviews a run's incidents per correlator version and takes the `lifecycle.yaml` actions, each audited; with it the **agent worker** (256 MiB cap), which runs the queued agent questions one at a time; `WORKERS=<n>` runs n workers on the queue, each with 1/n of the LLM rate (Milestone 7); stack running; after pulling the queue, `make db-migrate` first) | `make console` / `make console-stop` |
| Milestone 4 Step 7: export human corrections (`human_correction`, as `readonly`) as labeled data for a REVIEWED retrain (never automatic): one Parquet row per corrected incident with its provenance, round-trip checked; the last export stays if the check fails (stack running) | `make corrections` (`ARGS="--out <file.parquet>"`; default `data/corrections/corrections.parquet`) |
| Print a `CONSOLE_OPERATORS` entry for a console operator (prompts for the password twice; the user pastes it into the env file, then restarts the console) | `make console-user ARGS="<name>"` |
| **Milestone 7, Kubernetes (stretch):** recreate a local k3d cluster (`infra/k8s/`, joined to the Compose network) with the console on `127.0.0.1:8502` (2 replicas behind a load balancer, a client pinned to one) and the agent worker, autoscaled 1–3 by KEDA on the requests not finished (about 2 per worker; KEDA's pinned manifest is checked by its SHA-256); stops the Compose console and worker first; the env file's values go into a Kubernetes Secret through a pipe, never a file. `k8s-status`: pods, the Service, the autoscaler and memory. Needs k3d and the stack running (`make up`); the cluster idles at ~870 MiB, plus ~75 MiB for KEDA | `make k8s-up` / `make k8s-status` / `make k8s-down` |
| Start / stop the streaming correlator (Kafka `alarms` → Postgres `incidents` / `incident_alarms`; writes an incident once final, labeled by the `classifier@champion` pinned at start (none: unlabeled) with its field reports' text; needs `make detect` and `make sink`; state rebuilt from Postgres on start) | `make correlate` / `make correlate-stop` |
| Remove the detector job and its checkpoint (needed after a promotion or a state-layout change: the checkpoint is pinned to both; the job then re-scores the whole topic, ~18 min for ~1.26M rows on 2026-11-28) | `make detect-reset` |
| Milestone 2 Definition of done: replay a validation day, streamed alarms == offline scoring with the detector version the job pinned (IDs, exact scores, report); in the detector image; `make detect` running; stores the day's totals in `detection_reports` for Grafana | `make detect-check ARGS="--day 2013-12-03"` |
| **Milestone 3 Definition of done:** replay a validation day with its history, wait for the detector and the correlator to finish the run, then compare the streamed incidents with the offline correlation of the same stored alarms (evidence and field reports from the data files): IDs, membership, ranked candidates with exact scores, violations, report text, and labels with exact confidences (M4 Step 5); checks the running correlator's version; in the detector image; `make detect`, `make correlate` and `make sink` running. A test day only with `--final-eval` (M6 Step 3, once) | `make correlate-check ARGS="--day 2013-12-03"` |
| Remove caches and logs; with the stack up also MLflow runs beyond `models/retention.yaml` (registered and `evals/results-log.md`-cited runs kept; then `mlflow gc`, permanent) and, if the detector is stopped, its checkpoint and local champion copies | `make clean` (`make clean-plan` lists the runs first) |
| Replay processed days into Kafka `telemetry.raw` (stack running); `--inject` adds the days' split's SYNTHETIC faults and logs their change events | `make replay ARGS="--start 2013-11-04 [--end …] [--speed 0] [--run-id …] [--inject]"` |
| Kafka `telemetry.raw` → Postgres `telemetry_raw` (runs until Ctrl-C) | `make sink` (`ARGS="--idle-exit 10"` to stop when drained) |
| Regenerate Grafana dashboards (network KPIs, detection, detector health, correlation, classification and human actions) and the dead-detector / dead-correlator alert rules from `kpis.yaml` / `common/grafana.yaml` (never edit the JSON/YAML by hand; restart Grafana for a changed rule) | `make dashboards` |
| Milestone 1 Definition of done: replay twice, compare Kafka key order + Postgres rows | `make replay-check ARGS="--start 2013-11-04 --end 2013-11-10"` |

## Ports

Host ports, all on `127.0.0.1`: Postgres 5433 (5432 is often taken by a local Postgres), MLflow 5001, Grafana 3000 (user `admin`), Kafka 9092, console 8501 (`make console`).

## Ops agent, classifier, console

The ops agent drafts from the console through the agent worker's queue (`AGENT_ENABLED=true` + `LLM_PROVIDER` / `LLM_MODEL` / `LLM_API_KEY` in the env file: OpenAI `gpt-6-luna` on prepaid credit); the frozen eval set runs with `make agent-eval` (85.7% on validation, 2026-12-06). The classifier is tuned offline (`make classify`) and labels incidents in the streaming correlator; the console (`make console`) is built. Don't claim the rest works until it exists. **macOS:** xgboost needs `brew install libomp` (Linux and CI install `xgboost-cpu`).
