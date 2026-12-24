# CLAUDE.md — context for any LLM working in this repo

## Mission
Network Incident Agent watches a cellular network's telemetry, detects degrading cells, groups the alarm storm into **one incident**, ranks the likely **root node**, labels it (fault category, severity, owning team), and lets an ops engineer investigate with an agent that answers using **cited evidence**. A human approves every action. Portfolio project for a telecom Forward Deployed Engineer role, framed as a customer engagement (`PROJECT.md`).

Pipeline: Milan replay + fault injector → Kafka → Spark detector → correlator → XGBoost classifier → Postgres → Grafana, Streamlit console, ops agent (read-only tools); MLflow tracks, registers, and gates models. `docker compose up` starts it all. Details: `specs/00-overview.md`.

**Status:** v1 done (Milestones 1–6, 2026-12-07); test-week numbers are final (Rule 7). Current state and next step: `specs/HANDOFF.md` (local only, like the other working notes below) — **read first in every session, update last.** Don't claim a part works until it exists.

**Location:** `~/Projects/network_incident_agent`; never under `~/Desktop` or `~/Documents` (iCloud breaks `.venv` and Docker volumes).

## Everyday commands
Python 3.11 via `uv`; versions pinned in `uv.lock` (never edit by hand; use `uv add`). **All other targets, with their options and cautions: `docs/commands.md`** (`make help` lists them).

| Task | Command |
|---|---|
| First-time setup (venv + git hooks) | `make setup` |
| Everything CI runs — **before every commit** | `make check` (`make lint` / `make format` / `make typecheck` / `make test`) |
| Local stack (needs `.env`) | `make up` / `make down` (`make ps`, `make logs`) |
| Integration tests (stack running; not in CI) | `make test-integration` |

Ports, all `127.0.0.1`: Postgres 5433, MLflow 5001, Grafana 3000, Kafka 9092, console 8501, Phoenix 6006. **macOS:** xgboost needs `brew install libomp`. **Laptop limit:** memory is tight; keep containers memory-capped; Spark runs only under its Compose profile.

Command cautions (full text in `docs/commands.md`):
- `make final-eval` touches the test weeks only with `--final-eval`, from a clean commit, **once**; a rerun needs `--rerun "<reason>"` and a `DECISIONS.md` entry (exit 2 = refused).
- `make agent-eval` calls the LLM: never in CI (C7). `make agent-questions` never overwrites and uses validation days only.
- `make clean` with the stack up deletes MLflow runs and runs `mlflow gc` (permanent): run `make clean-plan` first.
- Refit `make baseline` after `make calibrate` or a `features.yaml` change. After a promotion or a state-layout change, `make detect-reset` (the detector checkpoint is pinned to both).
- Generated files are regenerated, never hand-edited: Grafana dashboards/alert rules (`make dashboards`). `correlation.yaml` is changed by hand only with the reason recorded.
- Human corrections (`make corrections`) feed a **reviewed** retrain, never an automatic one.

## Subagents
Set the model explicitly. Read-only exploration, summaries, and simple mechanical edits: `haiku` (pass `model: "haiku"` when spawning `Explore` or `general-purpose` for them). Design, debugging, and review: `sonnet` or `opus` (`eval-failure-reviewer` is `sonnet`; `/simplify` and `/code-review` keep their own models). A new agent in `.claude/agents/` declares `model:` in its frontmatter.

## Code conventions
- `src/` layout, one package per component (`common`, `producer`, …); add each new package to `[tool.hatch.build.targets.wheel]` and `[tool.mypy] packages` in `pyproject.toml`.
- Entity, KPI, team, fault, and state names come from `common.domain.load_domain()`; never string literals elsewhere. Build entity IDs with `domain.entity(<type>).make_id(...)`, never by string formatting.
- Every new behavior ships with a test in `tests/<package>/`. Tests that need Docker are marked `@pytest.mark.integration`.
- Tests use small hand-written fixtures, never Milan data files.
- Anything that fits or tunes on data must go through `common.splits` (`splits.require(day, Split.TRAIN)` or `VALIDATION`); never read test days outside the final evaluation.

## Code quality (no AI slop)
- **Search before you write.** Reuse what exists — the map of shared helpers is `docs/reuse.md` (e.g. `common.*`, `producer.replay.telemetry_for`, `streaming.offline.features_for`, `correlation.pipeline.correlate`, `classification.label.label`, `evaluation.report.score`, `evaluation.labels.mislabels`, `console.actions.act`, `tests/factories.py`, `tests/fakes.py`). Never copy a block into a second file; move it to `common/` or a shared test helper instead.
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
10. **Cost caps.** No open-ended billing on the LLM account: OpenAI prepaid credit with auto-recharge off (`DECISIONS.md` 2026-12-06); agent off by default; hard per-run call/token cap and max tool calls per question; every LLM call logged. No cloud resources in v1.
11. **Only aggregated, synthetic, or modeled data goes to the LLM.** Never secrets, env values, file paths, or raw config.
12. **Local services stay local.** All ports bound to `127.0.0.1`; no default passwords; secret scanning before every commit.
13. **Agent tools are read-only and parameterized.** The model never writes SQL; free text (e.g., incident reports) is passed as data, not instructions; citations are verified in code.
14. **No carrier branding or affiliation claims.** No carrier name or logo in the product, demo, or repo; no confidential employer material.
15. **One domain model.** Entity names, KPI names/units, fault types, and incident states come from `src/common/domain/` (`specs/01-domain-model.md`); never hard-code them elsewhere. The fault injector must not use the fault signatures.

Full list with enforcement points and per-milestone checklist: `specs/08-guardrails.md`.

## Where things are
| File | What it holds |
|---|---|
| `specs/HANDOFF.md` | Current state and next step (read first, update last) |
| `specs/` | What done means, read in order: `00-overview` (pipeline, Definition of done) … `09-evals`. Read the spec for the part you build. |
| `docs/commands.md` · `docs/reuse.md` | Every `make` target with cautions · shared helpers to reuse |
| `PROJECT.md` · `README.md` | Charter · technical design |
| `DECISIONS.md` · `BUILD_LOG.md` · `specs/HANDOFF.md` · `specs/milestones/` | **Local working notes, git-ignored, never committed** (since 2026-12-23): decisions · session journal · current state · each step's "Done when" |
| `evals/` | `cases/` (recorded cases) and `results-log.md` (measured numbers); plan in `specs/09-evals.md` |
| `.claude/` | Config for *building* the repo: `hooks/guard.py` (blocks `.env`, writes under `data/`/`uv.lock`/`.git`, force-push, `--no-verify`, email over network, non-local `docker -p`), `skills/`, `agents/eval-failure-reviewer` (read-only). **Only the user edits `settings.json` and `hooks/`.** |
| `src/` · `infra/` · `tests/` · `data/` | Code per component · Compose/Grafana/DB schema · tests (incl. the human-gate test) · downloaded data (git-ignored) + manifest |
