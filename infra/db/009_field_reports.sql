-- Milestone 4, step 2. Field reports: SYNTHETIC trouble tickets, operational data, not ground
-- truth (what they are: src/common/reports.py). Part of a replay run's timeline, like
-- change_events: the replay writes them for its run.
-- Idempotent: runs on a fresh volume (docker-entrypoint-initdb.d) and via `make db-migrate`.

\set ON_ERROR_STOP on

CREATE TABLE IF NOT EXISTS field_reports (
    replay_run_id text        NOT NULL,
    report_id     text        NOT NULL,  -- RPT-<n> (entities.yaml)
    site_id       text        NOT NULL,
    reported_at   timestamptz NOT NULL,
    text          text        NOT NULL,  -- SYNTHETIC; shown as data, never as instructions
    PRIMARY KEY (replay_run_id, report_id)
);
-- An incident gets the reports on its sites within its window.
CREATE INDEX IF NOT EXISTS field_reports_run_site_time_idx
    ON field_reports (replay_run_id, site_id, reported_at);

COMMENT ON TABLE field_reports IS
    'SYNTHETIC trouble tickets written by the report generator; operational data, not ground truth.';

-- Written with an upsert, like change events; nothing deletes them.
GRANT SELECT, INSERT, UPDATE ON field_reports TO pipeline_writer;
GRANT SELECT ON field_reports TO readonly, console_writer;
