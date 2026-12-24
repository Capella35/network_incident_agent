-- Milestone 10 step 2: the SYNTHETIC transport links beside the tree (Rule 9; specs/01-domain-model.md
-- section 2). A link's role (`entities.yaml` link_roles) fixes the types of end_a and end_b; the
-- loader (`producer.topology_db`) checks them, so the table does not repeat the domain (Rule 15).
-- Idempotent: runs on a fresh volume (docker-entrypoint-initdb.d) and via `make db-migrate`.

\set ON_ERROR_STOP on

BEGIN;
CREATE TABLE IF NOT EXISTS topology_links (
    link_id text PRIMARY KEY,
    role    text NOT NULL,
    end_a   text NOT NULL REFERENCES topology_nodes (node_id) ON DELETE CASCADE,
    end_b   text NOT NULL REFERENCES topology_nodes (node_id) ON DELETE CASCADE,
    CHECK (end_a <> end_b)
);
CREATE INDEX IF NOT EXISTS topology_links_end_a_idx ON topology_links (end_a);
CREATE INDEX IF NOT EXISTS topology_links_end_b_idx ON topology_links (end_b);
COMMENT ON TABLE topology_links IS
    'SYNTHETIC transport links (Milestone 10): site uplinks, aggregation ring, core uplinks. Not a real network.';

-- The topology loader replaces the whole topology in one transaction; everyone else only reads
-- (the console_writer role, narrowed in 010_console_reads.sql, gets nothing here).
GRANT SELECT, INSERT, UPDATE, DELETE ON topology_links TO pipeline_writer;
GRANT SELECT ON topology_links TO readonly;
COMMIT;
