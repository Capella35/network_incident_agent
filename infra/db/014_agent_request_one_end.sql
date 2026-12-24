-- Milestone 7 step 4 (/code-review): a request ends once. The key (request_id, state) let a
-- request be both `failed` (a peer's stranded sweep, when its worker's heartbeat went stale) and
-- `done` (that worker finishing after all). This index lets in only the first end; the queue's
-- `ON CONFLICT DO NOTHING` ignores the second, so `agent_writer` needs no grant beyond INSERT (S4).
\set ON_ERROR_STOP on

BEGIN;
CREATE UNIQUE INDEX IF NOT EXISTS agent_request_events_one_end_idx
    ON agent_request_events (request_id) WHERE state IN ('done', 'failed');
COMMIT;
