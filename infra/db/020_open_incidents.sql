-- Milestone 16 Step 4: an incident is stored at its first alarm and kept up to date until it is
-- final (src/correlation/service.py). `stored_at` is when its current version was stored: an
-- operator's action names the version it was decided on (src/console/actions.py).
-- Idempotent: runs on a fresh volume (docker-entrypoint-initdb.d) and via `make db-migrate`.
\set ON_ERROR_STOP on

-- Never regrouped again. Earlier rows were written once, when final.
ALTER TABLE incidents ADD COLUMN IF NOT EXISTS final boolean NOT NULL DEFAULT true;
-- Shown once, then merged into another incident by a later alarm: kept for the record, with no
-- alarms. Nothing deletes incidents.
ALTER TABLE incidents ADD COLUMN IF NOT EXISTS withdrawn boolean NOT NULL DEFAULT false;

BEGIN;
GRANT INSERT (final), UPDATE (final, withdrawn, stored_at) ON incidents TO pipeline_writer;
GRANT DELETE ON incident_alarms TO pipeline_writer;  -- an alarm moves with its incident
GRANT SELECT (stored_at, withdrawn) ON incidents TO console_writer;
COMMIT;
