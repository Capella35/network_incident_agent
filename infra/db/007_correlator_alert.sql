-- Milestone 3, step 9. What the dead-correlator alert reads.
-- Idempotent: runs on a fresh volume (docker-entrypoint-initdb.d) and via `make db-migrate`.

\set ON_ERROR_STOP on

-- The dead-correlator alert (src/common/grafana.py) looks up alarms stored after the latest
-- correlator heartbeat every minute; without this index that is a scan of all of alarms.
CREATE INDEX IF NOT EXISTS alarms_stored_idx ON alarms (stored_at);
