"""`infra/db/008_human_gate.sql` against the running Postgres (milestone 4, step 1; guardrail S4):
the console's role changes incident status and the human fields only and appends audit rows;
the pipeline's role never writes status or the human fields; `readonly` writes nothing. Every
write is rolled back."""

from __future__ import annotations

from collections.abc import Iterator
from datetime import datetime, timedelta
from typing import Any

import psycopg
import pytest
from psycopg.types.json import Jsonb

from common.db import Role
from common.domain import load_domain
from console import actions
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


@pytest.mark.parametrize(
    "query",
    [
        "SELECT count(*) FROM telemetry_raw",
        "SELECT count(*) FROM alarms",
        "SELECT count(*) FROM incident_alarms",
        "SELECT count(*) FROM incident_audit",
        "SELECT count(*) FROM field_reports",
        "SELECT fault_category FROM incidents LIMIT 1",
    ],
)
def test_the_console_writer_reads_only_what_an_action_needs(
    console: psycopg.Connection[Any], query: str
) -> None:
    """M4 Step 9: the pages read as `readonly`, so the writer keeps an action's reads only
    (`infra/db/010_console_reads.sql`)."""
    _refused(console, query)


def _level(node: str) -> str | None:
    return getattr(DOMAIN.topology_type_of(node), "name", None)


@pytest.fixture
def open_incident(console: psycopg.Connection[Any]) -> tuple[str, list[str]]:
    """An open incident: its ID, then its cells followed by its ranked candidates' nodes."""
    row = console.execute(
        "SELECT incident_id, affected_cells, root_candidates FROM incidents "
        "WHERE status = %s AND NOT withdrawn LIMIT 1",
        (LIFE.initial,),
    ).fetchone()
    if row is None:
        pytest.skip(f"no {LIFE.initial} incident stored: replay a day with the correlator")
    return str(row[0]), [*row[1], *(c["node_id"] for c in row[2])]


def _stored_at(conn: psycopg.Connection[Any], incident: str) -> datetime:
    row = conn.execute(
        "SELECT stored_at FROM incidents WHERE incident_id = %s", (incident,)
    ).fetchone()
    assert row is not None
    return row[0]  # type: ignore[no-any-return]


def test_an_action_on_an_earlier_version_of_the_incident_is_refused(
    console: psycopg.Connection[Any], open_incident: tuple[str, list[str]]
) -> None:
    """Milestone 16: an incident changes while alarms join it; nobody decides on what they did
    not see."""
    incident, _ = open_incident
    plain = next(n for n, a in LIFE.actions.items() if not a.corrects and LIFE.initial in a.from_)
    now = _stored_at(console, incident)
    earlier = now - timedelta(microseconds=1)
    with pytest.raises(actions.Refused, match="changed meanwhile"):
        actions.act(console, incident_id=incident, action=plain, operator=OPERATOR, seen=earlier)
    to = actions.act(console, incident_id=incident, action=plain, operator=OPERATOR, seen=now)
    assert to == LIFE.actions[plain].to


def test_a_correction_may_name_a_node_of_the_incidents_own_topology_only(
    console: psycopg.Connection[Any], open_incident: tuple[str, list[str]]
) -> None:
    incident, nodes = open_incident
    seen = _stored_at(console, incident)
    cells = [n for n in nodes if _level(n) == DOMAIN.topology_types()[-1].name]
    own = actions.own_topology(console, cells)
    levels = [DOMAIN.topology_type_of(n) for n in own]
    assert levels[0] is not None and levels[0].topology_level == 0  # the core first
    assert set(cells) <= set(own)
    assert {lv.name for lv in levels if lv} == {e.name for e in DOMAIN.topology_types()}
    (correcting,) = LIFE.correcting()
    fault = next(f for f in DOMAIN.faults.values() if f.is_real and len(f.root_levels) == 1)
    (level,) = fault.root_levels
    inside = next(n for n in own if _level(n) == level)
    row = console.execute(
        "SELECT node_id FROM topology_nodes WHERE NOT node_id = ANY(%s) ORDER BY node_id",
        ([*own, *nodes],),  # neither its topology nor a ranked candidate
    ).fetchall()
    outside = next((n for (n,) in row if _level(n) == level), None)
    if outside is None:
        pytest.skip(f"no {level} outside the incident's topology and candidates")
    with pytest.raises(actions.Refused, match="own topology"):
        actions.act(
            console,
            incident_id=incident,
            action=correcting,
            operator=OPERATOR,
            seen=seen,
            correction=actions.Correction(fault.name, outside),
        )
    to = actions.act(
        console,
        incident_id=incident,
        action=correcting,
        operator=OPERATOR,
        seen=seen,
        correction=actions.Correction(fault.name, inside),
    )
    assert to == LIFE.actions[correcting].to  # rolled back with the test's transaction
