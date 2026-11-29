"""`infra/db/005_incidents.sql` against the running Postgres (milestone 3, step 1): the writer
role stores an incident and its alarms; the schema refuses a root that is not candidate #1 and an
alarm in two incidents of one correlator version. Writes are rolled back."""

from __future__ import annotations

import uuid
from typing import Any

import psycopg
import pytest
from psycopg.types.json import Jsonb

from common.db import DbSettings, Role
from common.domain import load_domain
from tests.integration.conftest import unique

pytestmark = pytest.mark.integration

INSERT_INCIDENT = (
    "INSERT INTO incidents (incident_id, replay_run_id, opened_at, updated_at, settled,"
    " affected_cells, root_node_id, root_node_level, root_candidates, detector_model_version,"
    " correlator_version) VALUES (%s, %s, '2013-12-03 10:00+00', '2013-12-03 10:20+00', false,"
    " %s, %s, %s, %s, 'detector/1', %s)"
)
INSERT_LINK = (
    "INSERT INTO incident_alarms (incident_id, correlator_version, alarm_id) VALUES (%s, %s, %s)"
)


def _incident_id() -> str:
    return load_domain().entity("Incident").make_id(uuid=uuid.uuid4())


def ranked(*nodes: str) -> list[dict[str, Any]]:
    return [{"node_id": n, "score": 1.0, "signature": None} for n in nodes]


def _incident(
    conn: psycopg.Connection[Any], *, root: str, candidates: list[dict[str, Any]], version: str
) -> str:
    incident_id = _incident_id()
    level = load_domain().topology_types()[0].name
    conn.execute(
        INSERT_INCIDENT,
        (incident_id, unique("run"), ["c1", "c2"], root, level, Jsonb(candidates), version),
    )
    return incident_id


def test_incident_and_alarms_are_stored(writer_conn: psycopg.Connection[Any]) -> None:
    with writer_conn.transaction(force_rollback=True):
        inc = _incident(writer_conn, root="n1", candidates=ranked("n1", "n2"), version="v1")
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
        _incident(writer_conn, root=root, candidates=candidates, version="v1")


def test_an_alarm_is_in_one_incident_per_correlator_version(
    writer_conn: psycopg.Connection[Any],
) -> None:
    with writer_conn.transaction(force_rollback=True):
        first = _incident(writer_conn, root="n1", candidates=ranked("n1"), version="v1")
        second = _incident(writer_conn, root="n1", candidates=ranked("n1"), version="v1")
        other_version = _incident(writer_conn, root="n1", candidates=ranked("n1"), version="v2")
        writer_conn.execute(INSERT_LINK, (first, "v1", "a1"))
        writer_conn.execute(INSERT_LINK, (other_version, "v2", "a1"))  # a re-run: allowed
        with pytest.raises(psycopg.errors.UniqueViolation), writer_conn.transaction():
            writer_conn.execute(INSERT_LINK, (second, "v1", "a1"))
        with pytest.raises(psycopg.errors.ForeignKeyViolation), writer_conn.transaction():
            writer_conn.execute(INSERT_LINK, (second, "v2", "a2"))  # not the incident's version


def test_readonly_role_can_read_but_not_write_incidents() -> None:
    with DbSettings.from_env(Role.READONLY).connect() as conn:
        conn.execute("SELECT count(*) FROM incidents JOIN incident_alarms USING (incident_id)")
        refused = (psycopg.errors.InsufficientPrivilege, psycopg.errors.ReadOnlySqlTransaction)
        with pytest.raises(refused):
            conn.execute(INSERT_LINK, (_incident_id(), "v1", "a1"))
