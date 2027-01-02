.PHONY: help setup lint format typecheck test check data topology calibrate calibrate-transport baseline features candidates member evaluate validation-report correlation-report labels classify classification-report final-eval many-schedules left-out live-speed warning-rules growing-warnings early-changes agent-questions agent-eval agent-baseline demo tune-correlation train union diagnose separation promote rollback inject clean clean-stack clean-plan \
	env-check up down ps logs spark-smoke detect detect-stop correlate correlate-stop correlate-check console console-stop console-user k8s-up k8s-down k8s-status corrections detect-check detect-reset db-migrate db-topology replay sink replay-check dashboards \
	test-integration

# Local stack. .env is read by Compose and sourced for Python; its values are never printed.
COMPOSE := docker compose --env-file .env -f infra/docker-compose.yml
LOAD_ENV := set -a; . ./.env; set +a;
# Schema changes after 001_init.sql, in name order. Postgres runs infra/db/ only on an empty
# volume; `make db-migrate` applies these to an existing one. They must be idempotent
# (tests/test_db_migrations.py); each file sets ON_ERROR_STOP itself.
DB_MIGRATIONS := $(sort $(filter-out 001_init.sql,$(notdir $(wildcard infra/db/0*.sql))))
PSQL_ADMIN = $(COMPOSE) exec -T postgres sh -c 'psql -q -U "$$POSTGRES_USER" -d "$$POSTGRES_DB" -f /docker-entrypoint-initdb.d/$(1)'

help:  ## List targets
	@grep -E '^[a-z-]+:.*##' $(MAKEFILE_LIST) | awk -F':.*## ' '{printf "  %-17s %s\n", $$1, $$2}'

setup:  ## Create .venv from uv.lock and install the git hooks
	uv sync --frozen
	uv run pre-commit install

lint:  ## Ruff lint + format check
	uv run ruff check .
	uv run ruff format --check .

format:  ## Apply ruff formatting and safe fixes
	uv run ruff format .
	uv run ruff check --fix .

typecheck:  ## mypy (strict) on src/ and the Claude Code guard hook
	uv run mypy
	uv run mypy --strict .claude/hooks/guard.py

test:  ## Unit tests with coverage (integration tests excluded)
	uv run pytest -m "not integration" --cov --cov-report=term-missing

check: lint typecheck test  ## Everything CI runs (except the secret scan)

data:  ## Verify + process Milan files in data/raw, then build the topology (ARGS="--date ... --delete-raw")
	uv run python -m producer.data_prep $(ARGS)
	uv run python -m producer.topology

topology:  ## Rebuild only the SYNTHETIC topology from data/processed/subset.json
	uv run python -m producer.topology

calibrate:  ## Fit MODELED cell capacity on processed training days -> kpi_calibration.json
	uv run python -m producer.kpi_model

calibrate-transport:  ## Fit MODELED transport capacity (links, aggregation nodes) on training days -> transport_calibration.json (M10)
	uv run python -m producer.transport_load

baseline:  ## Fit the seasonal KPI baseline (cell, weekday, hour) on processed training days
	uv run python -m streaming.baseline $(ARGS)

features:  ## Compute detection features for a split and report time + memory (ARGS="--split validation --inject")
	uv run python -m streaming.features_check $(ARGS)

candidates: env-check  ## Train each detector candidate (own process: memory budget), score a validation day, log to MLflow (ARGS="--score-day 2013-12-02")
	@cands=$$(uv run python -c 'from models.detectors import CANDIDATES; print(*CANDIDATES)') && test -n "$$cands" || { echo "could not list the detector candidates"; exit 1; }; \
	for c in $$cands; do \
		$(LOAD_ENV) MLFLOW_DISABLE_AGENT_HINT=1 uv run python -m models.candidates --candidate $$c $(ARGS) || exit 1; \
	done

train: env-check  ## Optuna study per detector candidate (own process: memory budget) on validation weeks, then the comparison table (MLflow)
	@cands=$$(uv run python -c 'from models.detectors import CANDIDATES; print(*CANDIDATES)') && test -n "$$cands" || { echo "could not list the detector candidates"; exit 1; }; \
	for c in $$cands; do \
		$(LOAD_ENV) MLFLOW_DISABLE_AGENT_HINT=1 uv run python -m models.tune --candidate $$c $(ARGS) || exit 1; \
	done; \
	$(LOAD_ENV) MLFLOW_DISABLE_AGENT_HINT=1 uv run python -m models.tune --compare

evaluate: env-check  ## Step 5 check: untuned z-score at a fixed threshold vs the ground truth, logged to MLflow (ARGS="--threshold 4 [--start … --end …]")
	$(LOAD_ENV) MLFLOW_DISABLE_AGENT_HINT=1 uv run python -m evaluation.report $(ARGS)

validation-report: env-check  ## Milestone 2 validation report: champion vs tuned z-score baseline on validation weeks, both from MLflow (logged to detector-evaluation)
	$(LOAD_ENV) MLFLOW_DISABLE_AGENT_HINT=1 uv run python -m evaluation.validation_report $(ARGS)

correlation-report: env-check  ## Milestone 3 correlation report: the champion's validation alarms -> incidents + root ranking vs SYNTHETIC faults (logged to detector-evaluation)
	$(LOAD_ENV) MLFLOW_DISABLE_AGENT_HINT=1 uv run python -m evaluation.correlation_report $(ARGS)

# Polars holds buffers per thread: with every core, labeling a split passes the memory budget (R1).
LABELING = POLARS_MAX_THREADS=4 MLFLOW_DISABLE_AGENT_HINT=1

labels: env-check  ## Milestone 4 Step 3: a split's labeled incidents (champion -> correlator -> features + SYNTHETIC fault type): class counts and report presence; ARGS="--split train|validation"
	$(LOAD_ENV) $(LABELING) uv run python -m evaluation.labels $(ARGS)

classify: env-check  ## Milestone 4 Step 4: tune the fault classifier on validation weeks (Optuna), score the signature-only baseline, register classifier@champion if it mislabels fewer (exit 2 = refused; MLflow; stack running)
	$(LOAD_ENV) $(LABELING) uv run python -m models.classify $(ARGS)

classification-report: env-check  ## Milestone 4 classification report: classifier@champion vs the signature baseline on validation weeks (mislabels per category, constraint violations, confusion matrix; logged to detector-evaluation)
	$(LOAD_ENV) MLFLOW_DISABLE_AGENT_HINT=1 uv run python -m evaluation.classification_report $(ARGS)

final-eval: env-check  ## Milestone 6 final evaluation: every Definition of done bar on a split, one MLflow run in final-evaluation (ARGS="--split validation"; the test weeks only with --final-eval, from a clean commit, once)
	$(LOAD_ENV) MLFLOW_DISABLE_AGENT_HINT=1 uv run python -m evaluation.final_eval $(ARGS)

many-schedules: env-check  ## Milestone 15: baseline vs current correlator and classifier on 160 SYNTHETIC validation schedules, ranking and labels (logged to many-schedules); ARGS="--judgment" once, from a clean commit
	$(LOAD_ENV) MLFLOW_DISABLE_AGENT_HINT=1 uv run python -m evaluation.many_schedules $(ARGS)

left-out: env-check  ## Milestone 16: false incidents on training weeks, each scored fault-free by a detector fitted on the other three (logged to MLflow)
	$(LOAD_ENV) MLFLOW_DISABLE_AGENT_HINT=1 uv run python -m evaluation.left_out

warning-rules: env-check  ## Milestone 19: fixed rules that warn when the pipeline is wrong, on the 160 development schedules (no LLM call; logged to many-schedules)
	$(LOAD_ENV) MLFLOW_DISABLE_AGENT_HINT=1 uv run python -m evaluation.warning_report $(ARGS)

growing-warnings: env-check  ## Milestone 20: the "Check first" rule against today's console warnings on incidents still growing, 160 development schedules (no LLM call; logged to many-schedules)
	$(LOAD_ENV) MLFLOW_DISABLE_AGENT_HINT=1 uv run python -m evaluation.growing_warnings $(ARGS)

early-changes: env-check  ## Milestone 21: how often a new incident's root or label still changes, 160 development schedules (no LLM call; logged to many-schedules)
	$(LOAD_ENV) MLFLOW_DISABLE_AGENT_HINT=1 uv run python -m evaluation.early_changes $(ARGS)

live-speed: env-check  ## Milestone 16: the correlator with one interval per 10 minutes against the offline incidents, in memory (logged to MLflow; ARGS="--schedules 8")
	$(LOAD_ENV) MLFLOW_DISABLE_AGENT_HINT=1 uv run python -m evaluation.live_speed $(ARGS)

agent-questions: env-check  ## Milestone 5 Step D: freeze the agent eval set (evals/cases/agent/validation.jsonl) from a replay run's stored incidents + SYNTHETIC ground truth; never overwrites; ARGS="--run <replay run>"
	$(LOAD_ENV) uv run python -m evaluation.agent_questions $(ARGS)

agent-eval: env-check  ## Milestone 5 Step D: run the frozen agent eval set once on the configured model, fallback off, graded in code (calls the LLM: never in CI, C7; logged to detector-evaluation)
	$(LOAD_ENV) MLFLOW_DISABLE_AGENT_HINT=1 uv run python -m evaluation.agent_eval $(ARGS)

agent-baseline: env-check  ## Milestone 18 Step 3: a frozen validation set answered from the stored incidents alone, against a recorded agent eval run (no LLM call; logged to MLflow); ARGS="--cases <set> --agent-run <MLflow run>"
	$(LOAD_ENV) MLFLOW_DISABLE_AGENT_HINT=1 uv run python -m evaluation.agent_baseline $(ARGS)

tune-correlation: env-check  ## Milestone 3 Step 6: grid over the correlator's window / settle / signature weight on validation weeks (logged to detector-evaluation; correlation.yaml is changed by hand)
	$(LOAD_ENV) MLFLOW_DISABLE_AGENT_HINT=1 uv run python -m evaluation.correlation_tuning $(ARGS)

union: env-check  ## Union of the latest tuned detectors (each at its own threshold) vs each alone, on validation weeks (MLflow)
	$(LOAD_ENV) MLFLOW_DISABLE_AGENT_HINT=1 uv run python -m models.ensemble $(ARGS)

member: env-check  ## Fit a rule member's threshold on the train schedule, score champion / member / union there (ARGS="--member latency"; MLflow; then make promote ARGS="--candidate latency")
	$(LOAD_ENV) MLFLOW_DISABLE_AGENT_HINT=1 uv run python -m models.members $(ARGS)

diagnose: env-check  ## Why faults are missed: per-fault diagnosis of the latest tuned detectors on validation weeks (MLflow)
	$(LOAD_ENV) MLFLOW_DISABLE_AGENT_HINT=1 uv run python -m evaluation.misses $(ARGS)

promote: env-check  ## Promotion gate on validation weeks: register + alias the named candidate if it passes (ARGS="--candidate autoencoder")
	$(LOAD_ENV) MLFLOW_DISABLE_AGENT_HINT=1 uv run python -m models.promote $(ARGS)

rollback: env-check  ## Move the detector's champion alias back to the version it replaced
	$(LOAD_ENV) MLFLOW_DISABLE_AGENT_HINT=1 uv run python -m models.promote --rollback

separation:  ## Does a signal separate a fault type from normal busy rows? Validation weeks, stdout (ARGS="--fault-type congestion")
	MLFLOW_DISABLE_AGENT_HINT=1 uv run python -m evaluation.separation $(ARGS)

inject:  ## Write a split's SYNTHETIC fault schedule (ground truth, for evaluation) (ARGS="--split validation")
	uv run python -m producer.injector $(ARGS)

env-check:
	@test -f .env || { echo "No .env: cp .env.example .env, then set every password (12+ chars)"; exit 1; }

up: env-check  ## Start the local stack (Kafka, Postgres, Grafana, MLflow) and wait until healthy
	$(COMPOSE) up -d --wait

down:  ## Stop the stack, the detector job included (volumes kept)
	$(COMPOSE) --profile spark down

ps:  ## Service status
	$(COMPOSE) ps -a

logs:  ## Last 50 log lines per service
	$(COMPOSE) logs --tail=50

spark-smoke: env-check  ## One-off Spark local-mode job in the detector image (no stack needed)
	$(COMPOSE) --profile spark run --rm --no-deps --entrypoint python detector -c \
		"from pyspark.sql import SparkSession; print(SparkSession.builder.master('local[1]').getOrCreate().range(10).count())"

detect: env-check  ## Build the detector image and start the Spark job on the champion (Spark profile; make logs)
	$(COMPOSE) --profile spark up -d --build --wait detector

detect-stop: env-check  ## Stop the Spark detector job (its checkpoint is kept)
	$(COMPOSE) --profile spark stop detector

correlate: env-check  ## Start the streaming correlator (Kafka alarms -> Postgres incidents; needs make detect and make sink)
	$(COMPOSE) --profile spark up -d --build correlator

correlate-stop: env-check  ## Stop the streaming correlator (its state is rebuilt from Postgres on start)
	$(COMPOSE) --profile spark stop correlator

WORKERS ?= 1
console: env-check  ## Start the incident console on 127.0.0.1:8501, the agent worker(s) and Phoenix on 127.0.0.1:6006 (console profile; Phoenix secrets in the env file; stack running; operators from make console-user; WORKERS=<n> runs n workers, each with 1/n of the LLM rate)
	AGENT_WORKERS=$(WORKERS) $(COMPOSE) --profile console up -d --build --wait --scale agent-worker=$(WORKERS) console agent-worker phoenix

console-stop: env-check  ## Stop the incident console, the agent worker and Phoenix
	$(COMPOSE) --profile console stop console agent-worker phoenix

# Milestone 7: the console (2 replicas) and the agent worker on a local k3d cluster joined to the
# Compose network (the data services stay in Compose). The cluster is recreated each time, so
# its DNS entries for the Compose containers are current. The image is the one `make console`
# builds, streamed into the node for this machine's platform (a multi-platform export imports
# nothing, Step 0). The env file's values reach the `netops-env` Secret through a pipe: never a
# file or a command-line argument (Rule 8).
K8S := kubectl --context k3d-netops
K8S_NODE := k3d-netops-server-0
CONSOLE_IMAGE := $(shell awk '/image: netops-console:/ {print $$2; exit}' infra/docker-compose.yml)
# KEDA (Step 3) from its pinned release manifest, checked against its SHA-256 before it is applied
# (S5). The core manifest leaves out the admission webhooks (one pod fewer, R1); server-side apply,
# as KEDA's docs say: its CRDs are too large for the last-applied annotation.
KEDA_VERSION := 2.21.2
KEDA_SHA256 := b012c7786cf7800800de03aacd4b76615ca8c3bd08e12ba7d0f52040982ae57c
# Its manifest caps each pod at 1000 MiB; both used under 40 MiB in Step 4's burst (R1).
KEDA_MEMORY := 256Mi
KEDA_URL :=https://github.com/kedacore/keda/releases/download/v$(KEDA_VERSION)/keda-$(KEDA_VERSION)-core.yaml
K8S_ENV := POSTGRES_DB READONLY_PASSWORD CONSOLE_WRITER_PASSWORD AGENT_WRITER_PASSWORD \
	CONSOLE_OPERATORS AGENT_ENABLED LLM_PROVIDER LLM_MODEL LLM_API_KEY

k8s-up: env-check  ## Recreate the k3d cluster with the console on 127.0.0.1:8502 (2 replicas) and the agent worker (1-3, KEDA on the queue); stops the Compose console and worker (stack running; needs k3d)
	$(COMPOSE) --profile console build console
	$(COMPOSE) --profile console stop console agent-worker
	k3d cluster delete netops
	k3d cluster create --config infra/k8s/cluster.yaml
	docker save --platform linux/$$(docker version -f '{{.Server.Arch}}') $(CONSOLE_IMAGE) \
	  | docker exec -i $(K8S_NODE) ctr -n k8s.io images import -
	$(K8S) -n kube-system rollout status deploy/coredns --timeout=120s  # else the apps' first lookups fail
	@keda=$$(mktemp) && trap 'rm -f "$$keda"' EXIT && curl -fsSL -o "$$keda" $(KEDA_URL) \
	  && echo "$(KEDA_SHA256)  $$keda" | shasum -a 256 -c - \
	  && $(K8S) apply --server-side -f "$$keda"
	$(K8S) -n keda set resources deploy/keda-operator deploy/keda-metrics-apiserver --limits=memory=$(KEDA_MEMORY)
	$(K8S) -n keda rollout status deploy/keda-operator deploy/keda-metrics-apiserver --timeout=180s
	$(K8S) apply -f infra/k8s/app/namespace.yaml
	@$(LOAD_ENV) : "$${READONLY_PASSWORD:?}" "$${CONSOLE_WRITER_PASSWORD:?}" "$${AGENT_WRITER_PASSWORD:?}"; \
	POSTGRES_DB=$${POSTGRES_DB:-netops} AGENT_ENABLED=$${AGENT_ENABLED:-false} LLM_PROVIDER=$${LLM_PROVIDER:-openai}; \
	for k in $(K8S_ENV); do eval "printf '%s=%s\n' $$k \"\$$$$k\""; done \
	  | $(K8S) -n netops create secret generic netops-env --from-env-file=/dev/stdin
	$(K8S) apply -f infra/k8s/app/
	$(K8S) -n netops rollout status deploy/console deploy/agent-worker --timeout=180s

k8s-down:  ## Delete the k3d cluster (the Compose stack is untouched)
	k3d cluster delete netops

k8s-status:  ## The cluster's pods, the console Service, the worker's autoscaler and their memory use
	$(K8S) -n netops get pods,svc,scaledobject,hpa -o wide
	@$(K8S) top pods -A || echo "(memory figures appear about a minute after k8s-up)"

console-user:  ## Print a CONSOLE_OPERATORS entry (ARGS="<name>"; prompts for the password); paste it into the env file
	uv run python -m console.auth $(ARGS)

corrections: env-check  ## Milestone 4 Step 7: export human corrections (readonly role) as labeled data for a REVIEWED retrain, round-trip checked (ARGS="--out <file.parquet>"; default data/corrections/; stack running)
	$(LOAD_ENV) uv run python -m console.corrections $(ARGS)

detect-check: env-check  ## Milestone 2 Definition of done: replay a validation day, streamed alarms == offline (ARGS="--day 2013-12-03"; make detect first)
	$(COMPOSE) --profile spark run --rm --build detect-check $(ARGS)

correlate-check: env-check  ## Milestone 3 Definition of done: replay a validation day, streamed incidents == offline correlation (ARGS="--day 2013-12-03"; make detect, correlate, sink first)
	$(COMPOSE) --profile spark run --rm --build correlate-check $(ARGS)

live-check: env-check  ## Milestone 17: one validation day at a live pace (~4 h), every incident version watched, then == offline (ARGS="--day 2013-12-06"; make detect, correlate, sink first)
	$(COMPOSE) --profile spark run --rm --build live-check $(ARGS)

detect-reset: env-check  ## Remove the detector job and its checkpoint (needed after a promotion); then make detect
	$(COMPOSE) --profile spark rm --stop --force detector
	docker volume rm --force netops_spark-checkpoints

db-migrate: env-check  ## Create missing DB roles + set their passwords (000_roles.sh), then apply the idempotent migrations (DB_MIGRATIONS)
	@# the passwords by name from the loaded env (never printed): a running postgres keeps the env it started with
	@$(LOAD_ENV) $(COMPOSE) exec -T -e PIPELINE_WRITER_PASSWORD -e READONLY_PASSWORD -e CONSOLE_WRITER_PASSWORD -e AGENT_WRITER_PASSWORD \
		postgres sh /docker-entrypoint-initdb.d/000_roles.sh
	$(foreach m,$(DB_MIGRATIONS),$(call PSQL_ADMIN,$(m)) &&) true

db-topology: env-check  ## Load the SYNTHETIC topology CSVs into Postgres
	@$(LOAD_ENV) uv run python -m producer.topology_db

replay: env-check  ## Replay processed days into Kafka telemetry.raw (ARGS="--start 2013-11-04 --speed 0")
	@$(LOAD_ENV) uv run python -m producer.replay $(ARGS)

sink: env-check  ## Kafka telemetry.raw -> Postgres telemetry_raw (ARGS="--idle-exit 10"; Ctrl-C stops)
	@$(LOAD_ENV) uv run python -m producer.sink $(ARGS)

replay-check: env-check  ## Milestone 1 Definition of done: replay twice, compare Kafka keys + DB rows (ARGS="--start 2013-11-04 --end 2013-11-10")
	@$(LOAD_ENV) uv run python -m producer.replay_check $(ARGS)

dashboards:  ## Regenerate Grafana dashboards from kpis.yaml -> infra/grafana/dashboards/
	uv run python -m common.grafana

# Milestone 6: the demo, one command. A validation day (never a test day, Rule 7) whose
# SYNTHETIC faults the parity check has passed on (M3-M4); the check replays it after its clean
# history, waits for the detector and the correlator, and proves streamed == offline. The sink
# runs beside it: the correlator reads its evidence from what the sink writes (telemetry_raw),
# so it is stopped (SIGTERM: it finishes its batch) only once the check is done; its idle exit
# is a backstop if the check never starts.
DEMO_DAY := 2013-12-03
demo: env-check  ## Milestone 6: stack up -> migrations, topology, dashboards -> detector, correlator, console -> a fault-injected validation day replayed (correlate-check, the sink beside it) -> console + Grafana URLs. Needs processed data and the champions in MLflow; safe to rerun (each run is a new replay)
	$(MAKE) up
	$(MAKE) db-migrate
	$(MAKE) db-topology
	$(MAKE) dashboards
	$(MAKE) detect
	$(MAKE) correlate
	$(MAKE) console
	@$(LOAD_ENV) uv run python -m producer.sink --idle-exit 900 & sink=$$!; \
	trap 'kill $$sink 2>/dev/null; wait $$sink' EXIT; \
	$(MAKE) correlate-check ARGS="--day $(DEMO_DAY)"
	@echo "Demo ready (SYNTHETIC faults, topology and reports on $(DEMO_DAY)):"
	@echo "  console  http://127.0.0.1:8501   (an operator from CONSOLE_OPERATORS)"
	@echo "  Grafana  http://127.0.0.1:3000"
	@echo "  MLflow   http://127.0.0.1:5001"

test-integration: env-check  ## Integration tests against the running stack (not in CI)
	@$(LOAD_ENV) uv run pytest -m integration -p no:cacheprovider

# Guardrail R3. Container logs rotate on their own (x-base: json-file, 3 x 10 MB per service).
clean:  ## Caches + logs; with the stack up also MLflow runs beyond retention and (detector and correlator stopped) the checkpoint; data/ never touched
	rm -rf .pytest_cache .mypy_cache .ruff_cache .coverage htmlcov logs
	find . \( -path ./.venv -o -path ./data -o -path ./.git \) -prune -o \
		\( -name __pycache__ -type d -o -name '*.log' -type f \) -exec rm -rf {} +
	@if [ -f .env ] && $(COMPOSE) ps --status running --services 2>/dev/null | grep -qx mlflow; then \
		$(MAKE) --no-print-directory clean-stack; \
	else echo "stack not running: detector checkpoint and MLflow runs left as they are"; fi

# A running detector keeps its checkpoint: removing it mid-run loses its state and forces a full
# re-score (make detect-stop first, or make detect-reset). The correlator has no state of its own
# beyond Postgres rows and its Kafka offsets (both kept), but it mounts the champion copies too.
clean-stack: env-check  ## The stack part of make clean: checkpoint + champion copies (detector and correlator stopped), MLflow runs beyond models/retention.yaml, mlflow gc
	@if running=$$($(COMPOSE) --profile spark ps --status running --status restarting --status paused --status created \
			--services 2>/dev/null | grep -xE 'detector|correlator'); then \
		echo "$$(echo $$running) running: checkpoint and champion copies kept (make detect-stop and make correlate-stop, then make clean)"; \
	else $(MAKE) --no-print-directory detect-reset && $(COMPOSE) --profile spark rm --force correlator \
		&& docker volume rm --force netops_model-cache; fi
	@$(LOAD_ENV) uv run python -m models.prune
	@# the store URI is the mlflow service's --backend-store-uri (infra/docker-compose.yml)
	$(COMPOSE) exec -T mlflow sh -c 'MLFLOW_TRACKING_URI=http://localhost:5000 mlflow gc --backend-store-uri sqlite:////mlflow/mlflow.db'

clean-plan: env-check  ## List the MLflow runs make clean would delete (nothing is changed)
	@$(LOAD_ENV) uv run python -m models.prune --dry-run
