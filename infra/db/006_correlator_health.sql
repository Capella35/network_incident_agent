-- Milestone 3, step 7. One heartbeat row per batch of the streaming correlator
-- (src/correlation/service.py), like detector_heartbeats: what the health dashboard (Step 9)
-- and a stuck-correlator check read.
-- Idempotent: runs on a fresh volume (docker-entrypoint-initdb.d) and via `make db-migrate`.

\set ON_ERROR_STOP on

CREATE TABLE IF NOT EXISTS correlator_heartbeats (
    job_id             text        NOT NULL,  -- one per service process
    batch_id           bigint      NOT NULL,
    correlator_version text        NOT NULL,
    alarms_read        integer     NOT NULL CHECK (alarms_read >= 0),
    incidents_written  integer     NOT NULL CHECK (incidents_written >= 0),  -- upserts, this batch
    alarms_pending     integer     NOT NULL CHECK (alarms_pending >= 0),  -- not yet in an incident
    at                 timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (job_id, batch_id)
);
CREATE INDEX IF NOT EXISTS correlator_heartbeats_at_idx ON correlator_heartbeats (at);

-- The correlator asks each run's latest telemetry interval (its idle flush); the primary key
-- (run, cell, interval) cannot answer a max over a run's intervals.
CREATE INDEX IF NOT EXISTS telemetry_raw_run_time_idx ON telemetry_raw (replay_run_id, interval_start);

-- Inserted once each (ON CONFLICT DO NOTHING); nothing updates or deletes them.
GRANT SELECT, INSERT ON correlator_heartbeats TO pipeline_writer;
GRANT SELECT ON correlator_heartbeats TO readonly;
