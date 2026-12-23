-- System-design step 3 (DECISIONS 2026-12-22). The ops agent's request queue: the console
-- enqueues an operator's question; one agent worker (src/agent/worker.py) takes requests in
-- severity order and runs them one at a time. Insert-only, like the agent's runs: a request's
-- state is its latest event (none yet: queued), so `agent_writer` still updates and deletes
-- nothing. The worker's heartbeats tell the console that it is up, and paused or not.
-- Idempotent: runs on a fresh volume (docker-entrypoint-initdb.d) and via `make db-migrate`.

\set ON_ERROR_STOP on

BEGIN;
CREATE TABLE IF NOT EXISTS agent_requests (
    request_id   uuid        PRIMARY KEY,
    incident_id  text        NOT NULL,
    question     text        NOT NULL,
    operator     text        NOT NULL,  -- the logged-in operator who asked (C2: a human asks)
    requested_at timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS agent_requests_incident_idx ON agent_requests (incident_id);

-- What happened to a request, in order: running, then done (with its run) or failed.
CREATE TABLE IF NOT EXISTS agent_request_events (
    request_id uuid        NOT NULL REFERENCES agent_requests (request_id),
    at         timestamptz NOT NULL DEFAULT clock_timestamp(),
    state      text        NOT NULL CHECK (state IN ('running', 'done', 'failed')),
    run_id     uuid        REFERENCES agent_runs (run_id),  -- done: the stored run
    reason     text,                                         -- failed: why
    PRIMARY KEY (request_id, state),
    CHECK ((state = 'done') = (run_id IS NOT NULL)),
    CHECK ((state = 'failed') = (reason IS NOT NULL))
);

-- One row per heartbeat interval while the worker runs.
CREATE TABLE IF NOT EXISTS agent_worker_heartbeats (
    at           timestamptz NOT NULL DEFAULT now(),
    paused_until timestamptz            -- the circuit breaker is open until then
);
CREATE INDEX IF NOT EXISTS agent_worker_heartbeats_at_idx ON agent_worker_heartbeats (at);

COMMENT ON TABLE agent_requests IS 'Ops agent questions waiting for the agent worker (insert-only).';
COMMENT ON TABLE agent_request_events IS 'Ops agent request states, in order (insert-only).';

GRANT INSERT ON agent_requests, agent_request_events, agent_worker_heartbeats TO agent_writer;
GRANT SELECT ON agent_requests, agent_request_events, agent_worker_heartbeats TO readonly;
COMMIT;
