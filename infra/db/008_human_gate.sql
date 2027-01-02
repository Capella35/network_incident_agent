-- Milestone 4, step 1. The classifier's labels and the human gate on incidents
-- (specs/04-correlation.md incident record, specs/07-human-gate.md, guardrail S4).
-- Labels are written by the pipeline (classifier, Step 5); status and the human fields only by
-- the console's role, `console_writer` (created with its password by 000_roles.sh, which
-- `make db-migrate` runs first). Neither role can write the other's columns.
-- Idempotent: runs on a fresh volume (docker-entrypoint-initdb.d) and via `make db-migrate`.

\set ON_ERROR_STOP on

-- Labels: NULL until the classifier labels the incident. The category, severity and team values
-- come from common/domain/faults.yaml; severity and team follow the category's rule.
ALTER TABLE incidents ADD COLUMN IF NOT EXISTS fault_category text;
ALTER TABLE incidents ADD COLUMN IF NOT EXISTS severity text;
ALTER TABLE incidents ADD COLUMN IF NOT EXISTS owning_team text;
ALTER TABLE incidents ADD COLUMN IF NOT EXISTS classifier_confidence double precision
    CHECK (classifier_confidence BETWEEN 0 AND 1);
ALTER TABLE incidents ADD COLUMN IF NOT EXISTS classifier_model_version text;
-- Predictions that break a consistency constraint (specs/01-domain-model.md §4): flagged, never
-- hidden.
ALTER TABLE incidents ADD COLUMN IF NOT EXISTS label_violations text[] NOT NULL DEFAULT '{}';
-- The SYNTHETIC field reports attached to the incident by site and time (Step 2).
ALTER TABLE incidents ADD COLUMN IF NOT EXISTS reported_description text;

-- Human gate. The states and actions here and in incident_audit are common/domain/lifecycle.yaml's
-- (a test keeps them equal). These CHECKs come with their columns, so a database that already has
-- the columns keeps the old lists: changing the lifecycle needs a new migration that replaces them.
-- Which transitions are legal is enforced by the console's code (specs/07-human-gate.md), not here.
ALTER TABLE incidents ADD COLUMN IF NOT EXISTS status text NOT NULL DEFAULT 'open'
    CHECK (status IN ('open', 'approved', 'corrected', 'closed', 'escalated'));
ALTER TABLE incidents ADD COLUMN IF NOT EXISTS human_decision_by text;  -- the logged-in operator
ALTER TABLE incidents ADD COLUMN IF NOT EXISTS human_correction jsonb;  -- corrected labels / root

-- Every human action, in order: who, when, what, and the status before and after.
CREATE TABLE IF NOT EXISTS incident_audit (
    event_id    bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    incident_id text        NOT NULL REFERENCES incidents (incident_id),
    at          timestamptz NOT NULL DEFAULT now(),
    actor       text        NOT NULL,  -- the logged-in operator; never a service or the agent
    action      text        NOT NULL  -- a lifecycle.yaml action
        CHECK (action IN ('approve', 'correct', 'close', 'escalate')),
    from_status text        NOT NULL
        CHECK (from_status IN ('open', 'approved', 'corrected', 'closed', 'escalated')),
    to_status   text        NOT NULL
        CHECK (to_status IN ('open', 'approved', 'corrected', 'closed', 'escalated')),
    details     jsonb       NOT NULL DEFAULT '{}'
);
CREATE INDEX IF NOT EXISTS incident_audit_incident_idx ON incident_audit (incident_id, at);

COMMENT ON TABLE incident_audit IS
    'Human actions on incidents (console only); append-only. Incidents are on SYNTHETIC topology.';

-- The pipeline writes its own columns only: never status or the human fields (Rule 4). The
-- REVOKE drops a table-wide grant of an older 005 (and these column grants, re-made below): one
-- transaction, so a running correlator never sees the pipeline without its grants.
BEGIN;
REVOKE INSERT, UPDATE ON incidents FROM pipeline_writer;
GRANT INSERT (incident_id, replay_run_id, opened_at, updated_at, settled, affected_cells,
              root_node_id, root_node_level, root_candidates, constraint_violations,
              detector_model_version, correlator_version, stored_at,
              fault_category, severity, owning_team, classifier_confidence,
              classifier_model_version, label_violations, reported_description, final,
              continues_incident_id)
    ON incidents TO pipeline_writer;
GRANT UPDATE (stored_at, final, withdrawn, updated_at, settled, affected_cells, root_node_id, root_node_level,
              root_candidates, constraint_violations,
              fault_category, severity, owning_team, classifier_confidence,
              classifier_model_version, label_violations, reported_description,
              continues_incident_id)
    ON incidents TO pipeline_writer;
COMMIT;

-- The console changes status and the human fields only (S4); its audit rows are append-only
-- (no UPDATE or DELETE). Its reads were narrowed in 010_console_reads.sql (M4 step 9).
GRANT SELECT ON incidents, incident_alarms, alarms, telemetry_raw, change_events,
                topology_nodes, topology_edges, incident_audit TO console_writer;
GRANT UPDATE (status, human_decision_by, human_correction) ON incidents TO console_writer;
-- Not `at` or `event_id`: the database stamps when an action happened, the console cannot.
GRANT INSERT (incident_id, actor, action, from_status, to_status, details)
    ON incident_audit TO console_writer;

GRANT SELECT ON incident_audit TO readonly;
