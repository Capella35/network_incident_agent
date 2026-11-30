# Milestone 1 — Data + replay

**Goal:** Milan download script + manifest (license and contents confirmed); cell subset + topology generator; `docker-compose.yml` (Kafka, Spark, Postgres, Grafana, MLflow); replay producer → `telemetry.raw`; raw rows in Postgres `telemetry_raw`; one Grafana panel showing live cell traffic.

**Done when:** re-running the replay reproduces the same rows (same keys, same order).

**Domain model:** `entities.yaml`, `kpis.yaml`, loader + validation; topology tables (`specs/01-domain-model.md` §6).

**Guardrails due this milestone** (`specs/08-guardrails.md`): P3, P4, P5, S1, S2, S3, S5, S6, R1, R2, R5.

## Detailed plan

*Status: confirmed and started 2026-11-19. Estimate: ~8–12 h. Adjusted for laptop memory (see `DECISIONS.md` 2026-11-19).*

Each step ends with its own check. Commit after each step; one `BUILD_LOG.md` entry per session.

### Step 0 — Prerequisites (manual, ~30 min) — *done 2026-11-19*
- **Laptop resource check:** check free RAM, CPU, free disk, and Docker Desktop's memory limit; record in `BUILD_LOG.md` only whether they suffice, not the machine's specs. This sets the cell subset size (Step 4) and container memory limits (Step 6).
- **Files on disk** in `data/raw/`: `milano-grid.geojson` and `sms-call-internet-mi-2013-11-01.txt` (downloaded and verified 2026-11-14; grid MD5 re-checked 2026-11-19).
- Download the **training + validation weeks** (2013-11-04 → 2013-12-15) in weekly batches only when Step 3 is ready to process them, so raw files never pile up (~2.3 GB per week).
- **Done when:** resources recorded; both files in `data/raw/`.

### Step 1 — Tooling and feedback loop (~1 h) — *done 2026-11-19*
Set this up before any application code so every later step has tests, lint, and secret scanning.
- `pyproject.toml`: Python 3.11 (default; PySpark-compatible), `src/` layout, **pinned** dependency versions (S5). Tools: `ruff` (lint + format), `mypy`, `pytest`, `pytest-cov`.
- `Makefile` targets: `lint`, `typecheck`, `test`, `check` (all three), `data`, `replay`, `clean` (R3, can start minimal).
- `.pre-commit-config.yaml`: gitleaks (pinned tag) + ruff. Replaces the unversioned `.git/hooks/pre-commit` (S3).
- `.github/workflows/ci.yml`: on push and PR → gitleaks, `make check`. No Docker or data in CI.
- `.claude/settings.json`: deny edits to `.env` and to `data/**` except the README/manifest files.
- **Done when:** `make check` passes on an empty test suite; a commit containing a fake key is blocked locally and in CI.

### Step 2 — Domain model: entities + KPIs (~1 h) — *done 2026-11-19*
- `src/common/domain/entities.yaml`: Core, AggregationNode, Site, Cell, Alarm, Incident, ChangeEvent, Team, with the ID formats and relations in `specs/01-domain-model.md` §2.
- `src/common/domain/kpis.yaml`: the §3 KPI catalog (name, unit, meaning, bad direction, source, real/modeled/derived).
- `src/common/domain/loader.py`: loads + validates both files into one typed, frozen object (e.g., pydantic); ID-format regexes exposed for reuse.
- **Tests:** loader rejects a duplicate KPI name, an unknown unit, and a bad ID pattern; the valid YAML loads.
- **Done when:** no other module hard-codes an entity or KPI name (Rule 15); later steps import from here.

### Step 3 — Verify + process script (`make data`) (~2 h) — *done 2026-11-20*
- `src/producer/data_prep.py`, run one day at a time:
  1. Check the file's **MD5 against the published value** (hard-coded list of expected MD5s per file ID, taken from Dataverse); also compute SHA-256. Mismatch → stop.
  2. Parse: tab-separated, no header, 8 columns; empty field = 0.
  3. Filter to the cell subset (Step 4); **sum over country codes** per (square, interval).
  4. Fill missing (square, interval) rows with 0 and `data_gap = true`.
  5. Write `data/processed/traffic/<date>.parquet` (UTC timestamps).
  6. Append to `data/manifest.json`: file name, source DOI + file ID, download date, MD5, SHA-256, license (ODbL 1.0), row counts in/out.
  7. Optionally delete the raw file (`--delete-raw`).
- Never execute anything from the downloaded data (S6); the script only reads text.
- **Tests:** small hand-written fixture files (not Milan data): country-code summing, empty → 0, gap filling, UTC handling, MD5 mismatch rejected, manifest entry written.
- **Done when:** 2013-11-01 processes with 144 intervals per subset square; manifest has its entry; re-running gives the same SHA-256 for the output file.

### Step 4 — Cell subset + topology generator (~1.5 h) — *done 2026-11-20*
- **Subset:** a compact, contiguous block of grid squares in central Milan (so sites and aggregation nodes are geographically sensible). Size from Step 0: **~150 squares** (laptop memory; R5). Selection rule + list written to `data/processed/subset.json` and documented here.
- **Topology (synthetic, seeded):** 1 square = 1 Cell; cells → Sites by proximity (~3 sectors per site); sites → AggregationNodes by k-means on location (~8–12 sites per node, enough for backhaul faults to span several sites); all AGG nodes → `CORE-1`. Seed and parameters committed in `src/producer/topology_config.yaml`.
- Output: `data/processed/topology_nodes.csv`, `topology_edges.csv`, loaded into Postgres in Step 6.
- **Tests:** same seed → identical topology; every cell has exactly one parent chain to `CORE-1`; all IDs match the `entities.yaml` patterns; no aggregation node with < 3 sites.
- **Done when:** topology generated and labeled **synthetic** in `topology_meta.json` (instead of a CSV header comment, which would break CSV readers) and in `specs/02-telemetry.md`.

### Step 5 — Derived KPIs (modeled) (~1 h) — *done 2026-11-20*
The telemetry schema (`specs/02-telemetry.md`) carries `latency_ms` and `drop_rate`, so a first, simple model is needed here; Milestone 2 may refine it.
- `src/producer/kpi_model.py`: `load_ratio` = cell traffic ÷ modeled capacity (e.g., the cell's 99th-percentile training-week load × headroom); `latency_ms` and `drop_rate` rise non-linearly with `load_ratio`, plus small seeded noise. Parameters in config, seeded.
- **Tests:** deterministic for a fixed seed; monotonic in load; values within catalog ranges.
- **Done when:** values follow the daily pattern of real load; labeled **modeled** in the code docstring and docs.

### Step 6 — Docker Compose stack (~2 h) — *done 2026-11-22*
- `infra/docker-compose.yml`: Kafka (KRaft, no ZooKeeper), Postgres, Grafana, MLflow; Spark (single container) under the `spark` Compose profile, off by default — smoke check only this milestone. Docker Desktop capped at ~5 GB.
  - **All ports bound to `127.0.0.1`** (S1). **Pinned image tags**, no `latest` (S5). **Memory limit per container** sized from Step 0 (R1).
  - Passwords from `.env`; a startup check fails if any equals the `.env.example` placeholder; Grafana anonymous access off (S2).
- Kafka topics created by an init container: `telemetry.raw` (key `(cell_id, interval_start)`, 6 partitions by default) and `telemetry.dlq`, both with bounded `retention.ms` / `retention.bytes` (R2).
- `infra/db/001_init.sql`: `telemetry_raw` (PK `(replay_run_id, cell_id, interval_start)`), `topology_nodes`, `topology_edges`; DB users: `pipeline_writer` and `readonly` (S4 groundwork).
- **Done when:** `docker compose -f infra/docker-compose.yml up -d` starts all services healthy; `nc -z <laptop LAN IP> 5433` from another device fails (S1 check); `docker stats` within limits.
- **Verified 2026-11-22:** all services healthy (one-shot `preflight` / `kafka-init` exit 0, which `up --wait` accepts); ports 5433/3000/5001/9092 closed on the LAN address from the Mac, and Grafana unreachable from a phone on the same Wi-Fi; ~1.3 GiB in total, every container under its limit with 0 restarts (`tests/integration/test_stack_health.py`). MLflow server jobs turned off to fit its 768m limit (`DECISIONS.md` 2026-11-22).

### Step 7 — Replay producer → Kafka (~1.5 h) — *done 2026-11-22*
- `src/producer/replay.py`: reads processed parquet for a date range, joins topology + modeled KPIs, emits one message per (cell, interval) per `specs/02-telemetry.md`, with `schema_version` and `replay_run_id`.
- **Deterministic order:** sort by `(interval_start, cell_id)` before sending; key = `cell_id|interval_start`; idempotent producer (`enable.idempotence=true`, `acks=all`). Since order is only guaranteed per partition, "same order" means: same per-partition sequence of keys.
- Speed control: `--speed` (data minutes per wall second); `--max-rate` cap.
- Malformed rows (schema validation fails) → `telemetry.dlq` with the reason.
- Resolve the two **TODO** fields in `specs/02-telemetry.md` (`site_id` carried or joined; `schema_version`, `replay_run_id`) and update the schema doc.
- **Tests:** message builder against the schema; ordering function; a malformed row goes to the DLQ path (Kafka mocked).
- **Done when** *(added 2026-11-22; the plan had none)*: one real training day replayed gives 144 × 144 = 20,736 messages and 0 DLQ entries; read back, every key appears once and each partition holds its keys in source order.
- **Verified 2026-11-22:** `make replay ARGS="--start 2013-11-04 --speed 0"` sent 20,736 in ~2 s (partitions 3,411–3,501), 0 dead-lettered, 0 failed. Read back and compared with keys recomputed from the parquet + topology: 0 duplicates, 0 missing, all 6 partitions in source order; `telemetry.dlq` empty. Message schema in `src/common/telemetry.py`; the three TODO fields settled in `specs/02-telemetry.md`. Integration test `tests/integration/test_replay_kafka.py` repeats the check in throwaway topics.

### Step 8 — Postgres sink (~1 h) — *done 2026-11-22*
- `src/producer/sink.py` (plain Python consumer; Spark takes over feature work in Milestone 2): consumes `telemetry.raw`, upserts into `telemetry_raw` in batches, commits Kafka offsets only after the DB commit (at-least-once + idempotent upsert ⇒ effectively once).
- **Integration test** (marked, runs against the local stack, not CI): replay one day → row count = subset size × 144.
- **Verified 2026-11-22:** `make sink ARGS="--idle-exit 10"` drained the 2013-11-04 replay: 20,736 consumed and written in 42 batches, 0 dead-lettered → `telemetry_raw` has 20,736 rows (144 cells × 144 intervals). All five traffic column totals and the gap count match the source parquet exactly. A second run consumed 0 (offsets committed); the same day replayed again with the same run ID (41,472 deliveries in total) still leaves 20,736 rows; lag 0, DLQ empty. In-repo: `tests/integration/test_sink_stack.py` (throwaway topics, rolled back: every message delivered twice → one row each; bad JSON and schema failures → DLQ; Postgres-refused row isolated row by row).

### Step 9 — Grafana panel (~45 min) — *done 2026-11-22*
- Provisioned (as code) Postgres data source using the `readonly` user, and one dashboard: live traffic for a selectable cell/site, time series of `traffic_internet` + `latency_ms`. Panel names and units taken from `kpis.yaml`.
- Footer text on the dashboard: "Traffic: real (from BigDataChallenge contest, ODbL). Topology and latency: synthetic/modeled."
- **Done when:** the panel updates while a replay runs.
- **Verified 2026-11-22:** the dashboard is generated from `kpis.yaml` (`make dashboards`, `src/common/grafana.py`; a unit test fails on drift) and provisioned with a `readonly` data source. Live runs at `--speed 5` (one day ≈ 5 min) with `make sink` alongside: rows grew ~1,440 per 20 s; Grafana's API returned the live run through the panel's own SQL mid-run; the user watched run `step9-live-2013-11-07` grow in the browser (screenshot). Writes through Grafana are refused twice over (read-only transaction + role).

### Step 10 — Reproducibility check (Definition of done) (~45 min) — *done 2026-11-22*
- `make replay-check`: run the same replay twice with different `replay_run_id`s, then compare (a) the per-partition key sequences read back from Kafka and (b) the `telemetry_raw` rows (excluding `replay_run_id`) via an ordered hash. Must match exactly.
- Record the result in `BUILD_LOG.md`.
- **Verified 2026-11-22 — milestone Definition of done met:** `make replay-check ARGS="--start 2013-11-04 --end 2013-11-10"` (all of training week 1, 7 days): two runs of 145,152 messages each; read back 145,152 | 145,152; all 6 partitions with identical key sequences and identical payload SHA-256 (run ID blanked); `telemetry_raw` 145,152 | 145,152 rows, ordered MD5 `8530ca4a789314acefdce32217131f0a` for both. **RESULT: MATCH** (~2.5 min). Tests prove the check is sensitive: a reordered partition, a changed payload, and a 1e-9 change in one stored value are each reported as a mismatch.

### Step 11 — Close-out (~30 min) — *done 2026-11-22*
- Walk the guardrail checklist (P3, P4, P5, S1, S2, S3, S5, S6, R1, R2, R5); record each as pass/fail in `BUILD_LOG.md`.
- Update `README.md` quickstart (what now actually works), `specs/02-telemetry.md` (subset, time split confirmed), `DECISIONS.md` (subset size, Python version, partition count, KPI model), `CLAUDE.md` commands, and `specs/HANDOFF.md`.
- ODbL attribution link in README (P3).

### Decisions (confirmed 2026-11-19)
| Item | Choice |
|---|---|
| Python version | 3.11 |
| Subset size | ~150 squares, central Milan block (fits laptop memory) |
| Time split | as proposed in `specs/02-telemetry.md` (train 11-04→12-01, val 12-02→12-15, test 12-16→01-01) |
| `telemetry.raw` partitions | 6 |
| Raw → DB sink | Plain Python consumer in M1; Spark from M2 |
| Derived KPI model | Simple load-driven model in M1, refined in M2 if needed |

### Out of scope for this milestone
Fault injection, detectors, `faults.yaml`, alarms, correlation, classifier, console, agent (Milestones 2–5). Test-week files are not downloaded or processed until they are needed.

## Status

Started 2026-11-19. Steps 0–4 done: 2013-11-01 processed (4,842,625 rows → 20,736; reproducible); subset 144 squares; synthetic topology 1 core / 5 aggregation nodes / 48 sites / 144 cells. Step 5 done: calibrated on training week 1 (load_ratio p50 0.33 / p99 0.80). Step 6 done 2026-11-22: local stack (Kafka, Postgres, MLflow, Grafana; Spark profile) healthy and local-only; topology loaded into Postgres. Step 7 done 2026-11-22: `make replay` sends processed days to `telemetry.raw` (one day = 20,736 messages, exact and in order). Step 8 done 2026-11-22: `make sink` lands them in `telemetry_raw` effectively once (20,736 rows, totals match the source). Step 9 done 2026-11-22: Grafana dashboard generated from `kpis.yaml`, provisioned read-only, seen updating live. Step 10 done 2026-11-22: `make replay-check` on training week 1 → MATCH (Kafka key order per partition and Postgres rows identical across two runs): **the milestone's Definition of done is met.** Step 11 done 2026-11-22: all 11 guardrails due this milestone pass (`BUILD_LOG.md` 2026-11-22, step 11); P3 attribution links applied as the publisher words them; README status and quickstart reflect what works.

**Milestone 1 done 2026-11-22.** Next: Milestone 2 (`milestone-2.md`): write its detailed plan first.
