#!/bin/sh
# Creates the application roles and sets their passwords from .env (guardrail S4):
#   pipeline_writer  producer / sink / detector / correlator: telemetry, alarms, incidents
#   readonly         Grafana and, later, the ops agent: SELECT only, read-only transactions
#   console_writer   the console (milestone 4): incident status and human fields only
# Runs on the first start of an empty Postgres volume (docker-entrypoint-initdb.d), and again
# first in `make db-migrate`, so an existing volume gains new roles: idempotent (creates a role
# only if missing; re-sets every password to the current .env value).
# Passwords are passed as psql variables, never echoed.
set -eu

psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname "$POSTGRES_DB" \
  -v writer_pw="$PIPELINE_WRITER_PASSWORD" \
  -v readonly_pw="$READONLY_PASSWORD" \
  -v console_pw="$CONSOLE_WRITER_PASSWORD" <<'SQL'
SELECT format('CREATE ROLE %I', r) FROM unnest(ARRAY['pipeline_writer', 'readonly', 'console_writer']) AS r
WHERE NOT EXISTS (SELECT FROM pg_roles WHERE rolname = r) \gexec
ALTER ROLE pipeline_writer LOGIN PASSWORD :'writer_pw';
ALTER ROLE readonly LOGIN PASSWORD :'readonly_pw';
ALTER ROLE readonly SET default_transaction_read_only = on;
ALTER ROLE console_writer LOGIN PASSWORD :'console_pw';
SQL
