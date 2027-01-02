-- Milestone 3, step 1. Incidents opened by the correlator (src/correlation/) from detector
-- alarms only, never from ground truth (Rule 6), with their ranked root candidates in the
-- SYNTHETIC topology. Only the fields M3 fills (specs/04-correlation.md, incident record):
-- labels, report text, agent draft, human status and audit trail come with their milestones.
-- Idempotent: runs on a fresh volume (docker-entrypoint-initdb.d) and via `make db-migrate`.

\set ON_ERROR_STOP on

CREATE TABLE IF NOT EXISTS incidents (
    incident_id            text        PRIMARY KEY,  -- INC-<uuid5 of run, first alarm, correlator>
    replay_run_id          text        NOT NULL,
    -- Data time (interval starts), not wall time, so offline and streaming correlation agree.
    opened_at              timestamptz NOT NULL,     -- the first alarm's interval
    updated_at             timestamptz NOT NULL CHECK (updated_at >= opened_at),  -- the last alarm's interval
    settled                boolean     NOT NULL,     -- takes no more alarms (not the human status)
    affected_cells         text[]      NOT NULL CHECK (cardinality(affected_cells) > 0),
    root_node_id           text        NOT NULL,     -- the top-ranked candidate
    root_node_level        text        NOT NULL,     -- its topology level (common.domain)
    -- Ranked, best first: [{"node_id", "score", "signature", "matches"}, ...] ("matches": each
    -- signature's match, from M4 Step 6 on; older rows lack it)
    root_candidates        jsonb       NOT NULL CHECK (jsonb_typeof(root_candidates) = 'array'),
    -- The root is candidate #1. Not `=`: an empty list or a missing node_id gives NULL, which a
    -- CHECK lets through.
    CHECK (root_node_id IS NOT DISTINCT FROM root_candidates -> 0 ->> 'node_id'),
    constraint_violations  text[]      NOT NULL DEFAULT '{}',  -- recorded, never hidden
    detector_model_version text        NOT NULL,     -- e.g. detector/1
    correlator_version     text        NOT NULL,
    stored_at              timestamptz NOT NULL DEFAULT now(),
    UNIQUE (incident_id, correlator_version)  -- the target of incident_alarms' foreign key
);
CREATE INDEX IF NOT EXISTS incidents_run_opened_idx ON incidents (replay_run_id, opened_at);

-- Each alarm is in one incident per correlator version (incident IDs include the version, so
-- a re-run under a new version keeps the old incidents). No foreign key to alarms: the
-- detector sends an alarm to Kafka before it stores it in Postgres (src/streaming/job.py),
-- so the correlator can see it first.
CREATE TABLE IF NOT EXISTS incident_alarms (
    incident_id        text NOT NULL,
    correlator_version text NOT NULL,
    alarm_id           text NOT NULL,
    PRIMARY KEY (incident_id, alarm_id),
    UNIQUE (alarm_id, correlator_version),
    FOREIGN KEY (incident_id, correlator_version)
        REFERENCES incidents (incident_id, correlator_version)
);

-- Milestone 16: an incident is stored at its first alarm and kept up to date until it is final
-- (src/correlation/service.py). `stored_at` is when what it says was last changed: an operator's
-- action names the version it was decided on (src/console/actions.py).
-- final: never changed again (earlier rows were written once, when final). withdrawn: shown once,
-- then merged into another incident by a later alarm; kept for the record, without alarms.
ALTER TABLE incidents ADD COLUMN IF NOT EXISTS final boolean NOT NULL DEFAULT true;
ALTER TABLE incidents ADD COLUMN IF NOT EXISTS withdrawn boolean NOT NULL DEFAULT false;
-- Milestone 18: the incident a human had already acted on whose cause this one's alarms go on with
-- (that one takes no more alarms). A hint for the operator: nothing is merged or decided by it.
ALTER TABLE incidents ADD COLUMN IF NOT EXISTS continues_incident_id text
    REFERENCES incidents (incident_id) CHECK (continues_incident_id <> incident_id);

COMMENT ON TABLE incidents IS
    'Correlator incidents from detector alarms; topology SYNTHETIC, faults on injected replays SYNTHETIC.';

-- Nothing deletes incidents. The pipeline's INSERT and UPDATE on `incidents` are column grants in
-- 008_human_gate.sql (never status or the human fields), the only write grants it has there:
-- a table-wide grant here would reopen them on every `make db-migrate` until 008 runs.
GRANT SELECT ON incidents TO pipeline_writer;
-- DELETE: an alarm moves with its incident.
GRANT SELECT, INSERT, DELETE ON incident_alarms TO pipeline_writer;
GRANT SELECT ON incidents, incident_alarms TO readonly;
