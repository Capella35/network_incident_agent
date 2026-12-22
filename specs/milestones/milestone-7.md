# Milestone 7 — Kubernetes (stretch)

**Goal:** The parts of the stack that scale run on a local Kubernetes cluster: the console as several replicas behind a load balancer, and the agent worker autoscaled on the queue's length. The data services stay in Compose.

**Done when:** `make k8s-up` starts a local k3d cluster with the console (2 replicas, one Service, reachable on `127.0.0.1` only) and the agent worker (1 to 3 replicas, autoscaled by KEDA on the number of queued requests), both using the Compose stack's Postgres. A queue of at least 6 requests on different incidents scales the workers up and, once drained, back to 1; no request is run twice (checked in the database); every pod and the cluster stay within the memory budget, measured and recorded (R1). `make k8s-down` removes the cluster, and the Compose path (`make console`) still works unchanged. The milestone review (`/simplify` + `/code-review` medium) is applied in the last step.

**Guardrails due** (`specs/08-guardrails.md`): R1 (every pod has a memory limit; the cluster's own use measured), S1 (only `127.0.0.1`), S2 + Rule 8 (Kubernetes Secrets created from the env file by a `make` target, never written to a file or printed), S3, S4 (no new database grant beyond inserts on agent tables), S5 (cluster, KEDA and app images pinned, no `latest`), C1/C5 (more workers must not raise the call rate above the account's limits).

**Specs:** `specs/06-ops-agent.md` (request queue and worker), `specs/08-guardrails.md`, `DECISIONS.md` 2026-12-22 (queue, circuit breaker, answer cache).

## Detailed plan

*Status: **confirmed by the user 2026-12-22** (the decisions below as proposed). ~11–13 h of build plus the user's setup (Step 0).* One commit per step. `/simplify` and `/code-review` medium run once, in Step 4, over the milestone diff.

### Facts checked before the plan (2026-12-22)
- Tools on the machine: `kubectl` (client v1.36, from Docker Desktop); **no** `k3d`, `kind` or `helm`.
- Docker Desktop's memory limit today is below what the stack plus a cluster needs (budget below): the user raises it in Docker Desktop → Settings → Resources before Step 0. The machine's own specs are not recorded in the repo.
- Compose memory caps today: core services (Kafka, kafka-init, Postgres, MLflow, Grafana, preflight) ~3.0 GB; Spark detector + correlator ~2.0 GB; console + worker 0.75 GB; a replay check 1 GB. A full demo needs up to ~6.8 GB.
- The queue (migration 012) is built for **one** worker. Three things break with several, and Step 1 fixes them:
  1. **Claiming:** two workers can read the same "next" request. The fix stays insert-only: a worker claims by inserting its `running` event; the table's key `(request_id, state)` refuses a second one, so the loser takes the next request.
  2. **Stranded requests:** today a starting worker fails *every* running request. With several workers it would fail a live worker's run. Each worker needs an ID in its `running` events and heartbeats; a request is stranded only if its worker's heartbeat is stale.
  3. **Rate limit (C5):** the limiter is per run. Three workers running at once could send three times the calls per minute, so the per-worker limit becomes the account limit divided by the maximum number of workers.
- Streamlit keeps the login in its websocket session: several console replicas need **session affinity**, or a reconnect to another replica asks for the login again.
- Scale to zero conflicts with the console: with no worker there is no heartbeat, so the console says "worker not running" and offers no Draft. The minimum stays at **1 worker**.

### Decisions (confirmed by the user, 2026-12-22)
| Item | Proposed | Alternative | Why |
|---|---|---|---|
| Cluster tool | **k3d** (k3s in Docker), version pinned, created from a config file in `infra/k8s/` by `make k8s-up` | Docker Desktop's built-in Kubernetes; kind | Light (k3s), a built-in load balancer and metrics-server, ports mapped to `127.0.0.1`, reproducible from a file (Docker Desktop's cluster is switched on by hand in its GUI) |
| What moves | **Console and agent worker only**; Kafka, Postgres, MLflow, Grafana, Spark stay in Compose | The whole stack | These are the parts that scale; stateful services on a laptop cluster add storage work and memory without adding to the scaling story |
| Database access from pods | **The k3d cluster joins the Compose network**, pods reach `postgres` there (checked in Step 0) | Through the host's published `127.0.0.1:5433` | No new published port; fallback if Step 0's check fails |
| Autoscaler | **KEDA**, PostgreSQL scaler on the queued count, min 1, max 3, about 2 queued requests per worker | Kubernetes HPA on CPU | The worker waits on the LLM (low CPU), so CPU says nothing; queue length is what the scaling slide promises |
| Console replicas | **2**, one Service with `ClientIP` session affinity, exposed on `127.0.0.1:8502` | 1 replica | Shows the load balancer; 8502 so the Compose console on 8501 can still run |
| KEDA install | **The pinned release manifest** applied with `kubectl`, its version and checksum in the repo | Helm chart | No extra tool (helm is not installed); one pinned file |
| Demo traffic | **Real questions on ≥ 6 different incidents** (~$0.02 each on prepaid credit, ~$0.15 a demo; the answer cache and one open request per incident prevent repeats) | A fake model in the worker | A fake would be test code in production (no dead options); the cost is capped by the prepaid credit (C1) |

### Memory budget (R1; measured in Step 0 and Step 4)
| Part | Budget |
|---|---|
| k3s server + load balancer (Traefik off) | ~0.55 GB (measured in Step 0) |
| KEDA operator + metrics server | ~0.3 GB |
| Console 2 × 512 MiB | 1.0 GB |
| Worker 1–3 × 256 MiB | 0.25–0.75 GB |
| Compose core services (unchanged) | ~3.0 GB |
| Spark detector + correlator (only while detecting) | ~2.0 GB |
| **Total, worst case (Compose console and worker stopped)** | **~7.6 GB** |
| A replay check during the demo (`make demo`), if run at the same time | +1.0 GB |

### Step 0 — Setup and connectivity check (the user ~15 min; Claude ~1 h) — *done 2026-12-22*
- **The user:** raise Docker Desktop's memory limit (Settings → Resources) to fit the budget; install k3d with Homebrew (`brew install k3d`; the version is recorded).
- **Claude:** create a throwaway k3d cluster on the Compose network; from a pod, connect to Postgres as `readonly`; measure the idle cluster's memory; delete the cluster. Record the numbers and the chosen DB route.
- **Done when:** a pod reached Postgres, the idle cluster's memory is measured, and the cluster is gone.
- **Results:** k3d v5.9.0, k3s `rancher/k3s:v1.36.4-k3s1`; Docker Desktop's limit raised by the user. A throwaway cluster on `netops_default` (API on `127.0.0.1:6550`): pods resolve **`postgres`** (and `netops-postgres-1`) through the records k3d injects into CoreDNS, and `pg_isready` answers "accepting connections": the planned route works, no new published port. Idle memory: **~850 MiB** with k3s defaults, **~555 MiB with Traefik disabled** (server ~528 MiB, load balancer ~21 MiB; CoreDNS, metrics-server, local-path left on): Traefik is off in Step 2 (the console is exposed by the k3d load balancer, not an ingress). Two findings for Step 2: (1) `k3d image import` of a Docker Desktop image silently imports nothing (multi-platform export with absent layers); `docker save --platform linux/arm64` to a file, then importing the file, works; (2) k3d writes the Compose members' DNS records at cluster creation, so a recreated Postgres container (new IP) needs `k3d cluster start`/recreate to refresh them: `make k8s-up` recreates the cluster. The test cluster and image file were deleted.

### Step 1 — Several workers, safely (in Compose) (~3–4 h) — *done 2026-12-22*
- Migration 013: `worker_id` on `agent_request_events` (the `running` event) and `agent_worker_heartbeats`; still insert-only.
- `queue.claim`: insert the `running` event `ON CONFLICT DO NOTHING`; the first worker to insert runs it, others take the next request. `fail_stranded` fails only requests whose worker has no fresh heartbeat. `worker_status`: alive if any worker is fresh; paused if the latest beat says so.
- C5: each worker's limiter takes 1/n of the per-minute limits, n from `AGENT_WORKERS` in the environment (set by `make console WORKERS=n`, and by the cluster in Step 2 to its maximum replicas; 1 unless set). *Changed from the plan's `worker.max_replicas` in `agent.yaml`: the number of workers belongs to the deployment, not the agent's config.*
- **Done when:** two Compose workers (`docker compose ... --scale agent-worker=2`) with requests queued never run the same request (an integration test with two claimants on one request); a stopped worker's request is failed by the next start while a live worker's run is not; `make check` and `make test-integration` pass.
- **Results:** migration 013 (`worker_id` on the `running` event and on heartbeats); `queue.claim` (insert `ON CONFLICT DO NOTHING`; its row count says who won), `fail_stranded` per worker, `worker_status` counting live workers; each worker writes its first heartbeat before its first claim (else another worker's sweep could fail its run) and sweeps when idle, not only at start. `make console WORKERS=2`: two workers, two IDs, two heartbeats. Live: a request claimed by a worker that never beats was failed within 2 s, once, though both workers swept (the second insert ignored). Integration: the second claim on one request is refused under insert-only grants. Not run live: a live worker's run during a real LLM call (it costs); covered by the heartbeat condition and the unit tests. `make check` 1014 passed (93%); `make test-integration` 83 passed. The check left one request on the oldest incident, failed with "the agent worker stopped during the run" (question "Milestone 7 step 1 check: stranded sweep"; insert-only, kept).

### Step 2 — The cluster and the app tier (~3 h) — *done 2026-12-22*
- `infra/k8s/`: the k3d config (pinned k3s image, load balancer port `127.0.0.1:8502`, joins the Compose network), a namespace, Deployments for the console (2 replicas) and the worker (1), the console Service with `ClientIP` affinity, memory limits on every container, readiness probes (the console's health URL; the worker: a fresh heartbeat).
- `make k8s-up` (cluster, image import with `k3d image import`, Secrets from the loaded env by name, apply), `make k8s-down`, `make k8s-status`. The Compose console and worker are stopped by `k8s-up` (one worker fleet at a time).
- A CI test over the manifests (YAML only, no cluster): every image pinned, every container has a memory limit, no Secret value in a file, only `127.0.0.1` exposed.
- **Done when:** `make k8s-up` serves the console from both replicas (each answers on the Service) on `127.0.0.1:8502` only; a Draft is queued and run by the worker in the cluster; `make k8s-down` leaves no cluster.
- **Results:** `infra/k8s/cluster.yaml` (k3d config) and `infra/k8s/app/` (namespace, console Deployment + LoadBalancer Service, worker Deployment); `make k8s-up` / `k8s-status` / `k8s-down`; `tests/test_k8s_manifests.py` (7 tests, CI). Host ports: `127.0.0.1:8502` (console) and `127.0.0.1:6550` (API) only. Both console pods answer the health URL; with one deleted, the Service kept answering and a replacement was ready in seconds. One real question queued from a console pod was run by the cluster worker: `answered`, citations verified, 9 LLM calls, 7 tool calls. Memory, idle with all pods: node ~850 MiB + load balancer ~22 MiB (pods: console 44 + 44 MiB, worker 47 MiB). `make k8s-down` removes it all. Changes from the plan:
  - **Image:** streamed into the node's containerd (`docker save --platform … | ctr images import -`), not `k3d image import`: no temporary file.
  - **DNS:** `postgres` resolves because CoreDNS forwards to Docker's DNS on the Compose network (k3d's injected records hold only container names). The worker's first lookups failed until CoreDNS was ready (two restarts), so `k8s-up` waits for CoreDNS before the apps.
  - **No worker readiness probe:** it serves no traffic; its heartbeats already tell the console it is up.
  - **Pods:** run as non-root, with no API token and no capabilities.
- **Found, for Step 3 (needs the user):** that run took **428 s**. With `AGENT_WORKERS=3` each worker's limiter allows 2,000 tokens a minute (6,000 / 3, C5), and one call with the prompt and tool results is larger, so the worker made one call a minute. More workers add no throughput under the same account limit. **Resolved the same day:** the user read the account's limits (gpt-6-luna: 5,000 requests, 2,000,000 tokens a minute); C5 is now 60 requests and 120,000 tokens a minute (far below them, still a spending brake; 20 and 40,000 per worker with 3). The same question on another incident then took **20 s** (`answered`, 10 LLM calls, 8 tool calls). Console image `netops-console:workers-2`.

### Step 3 — Autoscaling the worker (~2 h)
- KEDA from its pinned release manifest; a `ScaledObject` for the worker with the PostgreSQL trigger (the queued count, as `readonly`, its password from a Secret through a `TriggerAuthentication`): min 1, max 3, polling and cool-down set for a demo.
- **Done when:** with ≥ 6 requests queued on different incidents the worker Deployment scales up to 3, the queue drains, and it returns to 1; the database shows each request run once; the scale events are recorded in `BUILD_LOG.md`.

### Step 4 — Measure, document, review (~2 h)
- `docker stats` / `kubectl top` during Step 3's run: every pod within its limit; the total within the budget (R1), recorded.
- README and `docs/commands.md`: the Kubernetes path, its make targets and the scaling demo; the write-up's scaling section updated from "planned" to "built locally", with what a production cluster would add (managed Postgres and Kafka, several nodes, an ingress with TLS).
- `/simplify` + `/code-review` medium over the milestone diff; DECISIONS, BUILD_LOG, HANDOFF.
- **Done when:** the milestone's Done when holds, the review is applied, and the guardrails due are walked and recorded.

### Known risks
- **Memory:** if Docker Desktop's limit is not raised, the cluster and the Compose stack cannot run together; Step 0 stops there.
- **Docker network join:** works (Step 0); the injected DNS records are refreshed only when the cluster is (re)created or started, so `make k8s-up` recreates it.
- **Streamlit behind a load balancer:** websockets through the k3d load balancer (Traefik) need affinity; a reconnect to the other replica asks for the login again (documented, not a defect).
- **KEDA version and k3s version** must match (KEDA's support table); both pinned together.

## Status

Plan confirmed 2026-12-22. **Steps 0–2 done 2026-12-22.** Next: Step 3 (autoscaling).
