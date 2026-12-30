-- Milestone 11 Step 7: the B-variant constraint fallback was dropped by its pre-registered
-- criterion on the hold-out (DECISIONS 2026-12-29), so the label's source is no longer stored.
-- 017 stays as history: on every run 017 adds the column (empty) and this file removes it again.
\set ON_ERROR_STOP on

ALTER TABLE incidents DROP COLUMN IF EXISTS label_source;
