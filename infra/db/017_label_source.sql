-- Milestone 11 Step 5 (B-variant): which labeler an incident's label came from: the classifier,
-- or the signature-only baseline where the classifier's label broke a domain constraint
-- (`classification.model.constraint_fallback`). NULL for an unlabeled incident and for incidents
-- written before this column. The pipeline writes it with the other labels (008_human_gate.sql);
-- the console pages read it as `readonly` (SELECT on the whole table).
\set ON_ERROR_STOP on

ALTER TABLE incidents ADD COLUMN IF NOT EXISTS label_source text;
GRANT INSERT (label_source), UPDATE (label_source) ON incidents TO pipeline_writer;
