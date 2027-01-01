-- Milestone 4, step 9. The console's pages read as `readonly`; `console_writer` is opened only
-- for an action (`console.actions.act`), so it keeps just what an action reads: the incident's
-- status, cells, ranked candidates and human fields, and the topology above its cells (where a
-- corrected root may lie). Its writes (008_human_gate.sql) are unchanged (guardrail S4).
-- Idempotent: runs on a fresh volume (docker-entrypoint-initdb.d) and via `make db-migrate`.

\set ON_ERROR_STOP on

BEGIN;
REVOKE SELECT ON incidents, incident_alarms, alarms, telemetry_raw, change_events,
                 topology_nodes, topology_edges, incident_audit, field_reports
    FROM console_writer;
GRANT SELECT (incident_id, status, affected_cells, root_candidates, human_decision_by,
              human_correction, stored_at, withdrawn)
    ON incidents TO console_writer;
GRANT SELECT (node_id, parent_id) ON topology_nodes TO console_writer;
COMMIT;
