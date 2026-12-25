-- Milestone 11 Step 2: SYNTHETIC dying gasps (a site's last message as its power fails, or a
-- false one), written by the replay for its run. Operational data, not ground truth.
\set ON_ERROR_STOP on

CREATE TABLE IF NOT EXISTS power_events (
    replay_run_id text        NOT NULL,
    event_id      text        NOT NULL,  -- PWR-<n> (entities.yaml)
    site_id       text        NOT NULL,
    sent_at       timestamptz NOT NULL,
    description   text        NOT NULL,
    PRIMARY KEY (replay_run_id, event_id)
);
CREATE INDEX IF NOT EXISTS power_events_run_site_time_idx
    ON power_events (replay_run_id, site_id, sent_at);

COMMENT ON TABLE power_events IS
    'SYNTHETIC dying gasps written by the fault injector (some lost, some false); operational data, not ground truth.';

GRANT SELECT, INSERT, UPDATE ON power_events TO pipeline_writer;
GRANT SELECT ON power_events TO readonly;
