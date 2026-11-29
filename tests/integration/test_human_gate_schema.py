"""`infra/db/008_human_gate.sql` against the running Postgres (milestone 4, step 1; guardrail S4):
the console's role changes incident status and the human fields only and appends audit rows;
the pipeline's role never writes status or the human fields; `readonly` writes nothing. Every
write is rolled back."""

from __future__ import annotations

from collections.abc import Iterator
from typing import Any

import psycopg
import pytest
from psycopg.types.json import Jsonb

from common.db import Role
from common.domain import load_domain
from tests.integration.conftest import REFUSED, insert_incident, ranked, settings_for

pytestmark = pytest.mark.integration

DOMAIN = load_domain()
LIFE = DOMAIN.lifecycle
ROOT = DOMAIN.topology_types()[0].make_id(n=1)  # the core
ACTION = next(iter(LIFE.actions.values()))  # any action from the initial status
assert LIFE.initial in ACTION.from_
FAULT = next(name for name, f in DOMAIN.faults.items() if f.is_real)
OPERATOR = "operator-test"
AUDIT = "INSERT INTO incident_audit (incident_id, actor, action, from_status, to_status) "
DECISION = (OPERATOR, ACTION.name, LIFE.initial, ACTION.to)


@pytest.fixture
def console() -> Iterator[psycopg.Connection[Any]]:
    with settings_for(Role.CONSOLE_WRITER).connect() as conn, conn.transaction(force_rollback=True):
        yield conn


@pytest.fixture
def stored_incident(console: psycopg.Connection[Any]) -> str:
    row = console.execute("SELECT incident_id FROM incidents LIMIT 1").fetchone()
    if row is None:
        pytest.skip("no incidents stored: replay a day with make detect, sink and correlate")
    return str(row[0])


def _refused(conn: psycopg.Connection[Any], query: str, params: tuple[Any, ...] = ()) -> None:
    with pytest.raises(REFUSED), conn.transaction():  # a savepoint: the test goes on after it
        conn.execute(query, params)


def test_console_changes_status_and_human_fields_and_appends_audit(
    console: psycopg.Connection[Any], stored_incident: str
) -> None:
    console.execute(
        "UPDATE incidents SET status = %s, human_decision_by = %s, human_correction = %s "
        "WHERE incident_id = %s",
        (ACTION.to, OPERATOR, Jsonb({"fault_category": FAULT}), stored_incident),
    )
    console.execute(AUDIT + "VALUES (%s, %s, %s, %s, %s)", (stored_incident, *DECISION))
    row = console.execute(
        "SELECT status, human_decision_by FROM incidents WHERE incident_id = %s",
        (stored_incident,),
    ).fetchone()
    assert row == (ACTION.to, OPERATOR)


@pytest.mark.parametrize(
    ("query", "values"),
    [
        ("UPDATE incidents SET fault_category = %s WHERE incident_id = %s", (FAULT,)),
        ("UPDATE incidents SET root_node_id = %s WHERE incident_id = %s", (ROOT,)),
        ("UPDATE incidents SET settled = NOT settled WHERE incident_id = %s", ()),
        ("DELETE FROM incidents WHERE incident_id = %s", ()),
        (
            "INSERT INTO incident_alarms (incident_id, correlator_version, alarm_id) "
            "VALUES (%s, 'v', 'a')",
            (),
        ),
        ("UPDATE incident_audit SET actor = %s WHERE incident_id = %s", ("someone else",)),
        ("DELETE FROM incident_audit WHERE incident_id = %s", ()),
        (  # the database stamps the time of an action, not the console
            "INSERT INTO incident_audit (at, incident_id, actor, action, from_status, to_status) "
            "VALUES ('2013-01-01', %s, %s, %s, %s, %s)",
            DECISION,
        ),
    ],
)
def test_console_cannot_touch_labels_root_alarms_or_rewrite_audit(
    console: psycopg.Connection[Any], stored_incident: str, query: str, values: tuple[Any, ...]
) -> None:
    params = (
        (stored_incident, *values) if query.startswith("INSERT") else (*values, stored_incident)
    )
    _refused(console, query, params)


@pytest.mark.parametrize(
    ("query", "value"),
    [
        ("UPDATE incidents SET status = %s WHERE incident_id = %s", ACTION.to),
        ("UPDATE incidents SET human_decision_by = %s WHERE incident_id = %s", "pipeline"),
    ],
)
def test_the_pipeline_cannot_take_a_human_decision(
    writer_conn: psycopg.Connection[Any], query: str, value: str
) -> None:
    with writer_conn.transaction(force_rollback=True):
        incident = insert_incident(writer_conn, root=ROOT, candidates=ranked(ROOT), version="v")
        _refused(writer_conn, query, (value, incident))


def test_the_pipeline_cannot_write_the_audit_trail(writer_conn: psycopg.Connection[Any]) -> None:
    with writer_conn.transaction(force_rollback=True):
        incident = insert_incident(writer_conn, root=ROOT, candidates=ranked(ROOT), version="v")
        _refused(writer_conn, AUDIT + "VALUES (%s, %s, %s, %s, %s)", (incident, *DECISION))


def test_a_new_incident_opens_in_the_initial_status_with_no_decision(
    writer_conn: psycopg.Connection[Any],
) -> None:
    with writer_conn.transaction(force_rollback=True):
        incident = insert_incident(writer_conn, root=ROOT, candidates=ranked(ROOT), version="v")
        row = writer_conn.execute(
            "SELECT status, human_decision_by, label_violations FROM incidents "
            "WHERE incident_id = %s",
            (incident,),
        ).fetchone()
    assert row == (LIFE.initial, None, [])


def test_readonly_cannot_write_the_audit_trail() -> None:
    with settings_for(Role.READONLY).connect() as conn, conn.transaction(force_rollback=True):
        conn.execute("SELECT count(*) FROM incident_audit")
        with pytest.raises(REFUSED):
            conn.execute(AUDIT + "VALUES (%s, %s, %s, %s, %s)", (ROOT, *DECISION))
