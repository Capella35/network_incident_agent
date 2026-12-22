-- Milestone 7, step 1 (DECISIONS 2026-12-22). Several agent workers on one queue: each worker
-- names itself in the `running` event it claims a request with, and in its heartbeats, so a
-- request is stranded only when its own worker stopped beating. Still insert-only: the claim is
-- the `running` insert, which the key (request_id, state) lets only one worker make.
-- Idempotent: runs on a fresh volume (docker-entrypoint-initdb.d) and via `make db-migrate`.

\set ON_ERROR_STOP on

BEGIN;
ALTER TABLE agent_request_events ADD COLUMN IF NOT EXISTS worker_id text;  -- running: who runs it
ALTER TABLE agent_worker_heartbeats ADD COLUMN IF NOT EXISTS worker_id text;
CREATE INDEX IF NOT EXISTS agent_worker_heartbeats_worker_idx
    ON agent_worker_heartbeats (worker_id, at);
COMMIT;
