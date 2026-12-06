-- Milestone 5, step A. The ops agent's drafts and their traces (specs/06-ops-agent.md,
-- guardrails C6, A5, S4). The runner code (never a model tool) inserts one run with its steps
-- when the run ends, as `agent_writer`, which can insert here and nothing else: no incident
-- field, no audit row, no update or delete. The console and Grafana read them as `readonly`.
-- A draft is for a human; it never changes an incident.
-- Idempotent: runs on a fresh volume (docker-entrypoint-initdb.d) and via `make db-migrate`.

\set ON_ERROR_STOP on

BEGIN;
CREATE TABLE IF NOT EXISTS agent_runs (
    run_id         uuid        PRIMARY KEY,
    incident_id    text        NOT NULL,
    question       text        NOT NULL,
    operator       text        NOT NULL,  -- the logged-in operator who asked (C2: a human asks)
    provider       text        NOT NULL,
    model          text        NOT NULL,  -- the model that wrote the answer (the fallback's if it switched)
    started_at     timestamptz NOT NULL,
    finished_at    timestamptz NOT NULL CHECK (finished_at >= started_at),
    status         text        NOT NULL CHECK (status IN ('answered', 'unverified', 'failed')),
    answer         jsonb,                 -- the structured answer (06-ops-agent.md §5); none if failed
    check_errors   text[]      NOT NULL DEFAULT '{}',  -- why an answer is unverified
    failure_reason text,                  -- why a run failed ("no draft yet")
    llm_calls      integer     NOT NULL CHECK (llm_calls >= 0),
    tool_calls     integer     NOT NULL CHECK (tool_calls >= 0),
    tokens_in      integer     NOT NULL CHECK (tokens_in >= 0),
    tokens_out     integer     NOT NULL CHECK (tokens_out >= 0),
    CHECK ((status = 'failed') = (answer IS NULL)),
    CHECK ((status = 'failed') = (failure_reason IS NOT NULL))
);
CREATE INDEX IF NOT EXISTS agent_runs_incident_idx ON agent_runs (incident_id, started_at);

-- The run's trace (C6): every LLM call and tool call, in order.
CREATE TABLE IF NOT EXISTS agent_steps (
    run_id     uuid        NOT NULL REFERENCES agent_runs (run_id),
    step       integer     NOT NULL CHECK (step >= 1),
    kind       text        NOT NULL CHECK (kind IN ('llm', 'tool')),
    at         timestamptz NOT NULL,
    model      text,       -- llm: the model called
    outcome    text,       -- llm: ok, or the retry / fallback / failure reason
    tokens_in  integer     CHECK (tokens_in >= 0),
    tokens_out integer     CHECK (tokens_out >= 0),
    reasoning  text,       -- llm: the model's text for this step
    tool       text,       -- tool: its name, as the model asked for it
    params     jsonb,      -- tool: the validated parameters (or the rejected ones)
    result     jsonb,      -- tool: a summary of the result
    error      text,       -- tool: the structured error returned to the model
    PRIMARY KEY (run_id, step),
    CHECK ((kind = 'tool') = (tool IS NOT NULL))
);

COMMENT ON TABLE agent_runs IS
    'Ops agent drafts over SYNTHETIC topology/faults and MODELED KPIs; drafts for a human, never incident fields.';
COMMENT ON TABLE agent_steps IS 'Ops agent run traces (guardrail C6).';

GRANT USAGE ON SCHEMA public TO agent_writer;
GRANT INSERT ON agent_runs, agent_steps TO agent_writer;
GRANT SELECT ON agent_runs, agent_steps TO readonly;
COMMIT;
