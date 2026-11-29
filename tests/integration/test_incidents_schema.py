"""`infra/db/005_incidents.sql` against the running Postgres (milestone 3, step 1): the writer
role stores an incident and its alarms; the schema refuses a root that is not candidate #1 and an
alarm in two incidents of one correlator version. Writes are rolled back."""

from __future__ import annotations

from typing import Any

import psycopg
import pytest

from common.db import Role
from tests.integration.conftest import REFUSED, incident_id, insert_incident, ranked, settings_for

pytestmark = pytest.mark.integration

INSERT_LINK = (
    "INSERT INTO incident_alarms (incident_id, correlator_version, alarm_id) VALUES (%s, %s, %s)"
)


def test_incident_and_alarms_are_stored(writer_conn: psycopg.Connection[Any]) -> None:
    with writer_conn.transaction(force_rollback=True):
        inc = insert_incident(writer_conn, root="n1", candidates=ranked("n1", "n2"), version="v1")
        writer_conn.execute(INSERT_LINK, (inc, "v1", "a1"))
        writer_conn.execute(INSERT_LINK, (inc, "v1", "a2"))
        n = writer_conn.execute(
            "SELECT count(*) FROM incident_alarms WHERE incident_id = %s", (inc,)
        ).fetchone()
        assert n == (2,)
        writer_conn.execute("UPDATE incidents SET settled = true WHERE incident_id = %s", (inc,))


@pytest.mark.parametrize(
    ("root", "candidates"),
    [("n2", ranked("n1", "n2")), ("n1", []), ("n1", [{"score": 1.0}])],
    ids=["not-first", "no-candidates", "no-node-id"],
)
def test_root_must_be_the_first_candidate(
    writer_conn: psycopg.Connection[Any], root: str, candidates: list[dict[str, Any]]
) -> None:
    with writer_conn.transaction(force_rollback=True), pytest.raises(psycopg.errors.CheckViolation):
        insert_incident(writer_conn, root=root, candidates=candidates, version="v1")


def test_an_alarm_is_in_one_incident_per_correlator_version(
    writer_conn: psycopg.Connection[Any],
) -> None:
    with writer_conn.transaction(force_rollback=True):
        first = insert_incident(writer_conn, root="n1", candidates=ranked("n1"), version="v1")
        second = insert_incident(writer_conn, root="n1", candidates=ranked("n1"), version="v1")
        other_version = insert_incident(
            writer_conn, root="n1", candidates=ranked("n1"), version="v2"
        )
        writer_conn.execute(INSERT_LINK, (first, "v1", "a1"))
        writer_conn.execute(INSERT_LINK, (other_version, "v2", "a1"))  # a re-run: allowed
        with pytest.raises(psycopg.errors.UniqueViolation), writer_conn.transaction():
            writer_conn.execute(INSERT_LINK, (second, "v1", "a1"))
        with pytest.raises(psycopg.errors.ForeignKeyViolation), writer_conn.transaction():
            writer_conn.execute(INSERT_LINK, (second, "v2", "a2"))  # not the incident's version


def test_readonly_role_can_read_but_not_write_incidents() -> None:
    with settings_for(Role.READONLY).connect() as conn:
        conn.execute("SELECT count(*) FROM incidents JOIN incident_alarms USING (incident_id)")
        with pytest.raises(REFUSED):
            conn.execute(INSERT_LINK, (incident_id(), "v1", "a1"))
