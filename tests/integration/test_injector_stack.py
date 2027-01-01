"""Change events, field reports and power events into the running Postgres as
`pipeline_writer` (rolled back)."""

from __future__ import annotations

from datetime import UTC, datetime
from typing import Any

import psycopg
import pytest

from common.changes import ChangeEvent
from common.db import Role
from common.power import PowerEvent, PowerKind
from common.reports import FieldReport
from producer import injector as inj
from producer import reports
from tests.integration.conftest import settings_for, unique

pytestmark = pytest.mark.integration


def test_change_events_upsert_per_run(writer_conn: psycopg.Connection[Any]) -> None:
    run = unique("it-changes")
    t = datetime(2013, 12, 2, 9, 0, tzinfo=UTC)
    events = [
        ChangeEvent("CHG-1", "SITE-1", t),
        ChangeEvent("CHG-2", "SITE-2", t),
    ]
    with writer_conn.transaction() as outer:
        inj.write_change_events(writer_conn, run, events)
        inj.write_change_events(writer_conn, run, events)  # re-run: upsert, no duplicates
        rows = writer_conn.execute(
            "SELECT change_id, site_id FROM change_events WHERE replay_run_id = %s ORDER BY 1",
            (run,),
        ).fetchall()
        raise psycopg.Rollback(outer)
    assert rows == [("CHG-1", "SITE-1"), ("CHG-2", "SITE-2")]


def test_field_reports_upsert_per_run_and_the_console_can_read_them(
    writer_conn: psycopg.Connection[Any],
) -> None:
    run = unique("it-reports")
    t = datetime(2013, 12, 2, 9, 0, tzinfo=UTC)
    made = [FieldReport("RPT-1", "SITE-1", t, "first"), FieldReport("RPT-2", "SITE-2", t, "x")]
    with writer_conn.transaction(force_rollback=True):
        reports.write_field_reports(writer_conn, run, made)
        reports.write_field_reports(writer_conn, run, made)  # re-run: upsert, no duplicates
        rows = writer_conn.execute(
            "SELECT report_id, site_id, text FROM field_reports WHERE replay_run_id = %s "
            "ORDER BY 1",
            (run,),
        ).fetchall()
    assert rows == [("RPT-1", "SITE-1", "first"), ("RPT-2", "SITE-2", "x")]
    with settings_for(Role.READONLY).connect() as conn:  # the console's pages (M4 Step 9)
        conn.execute("SELECT count(*) FROM field_reports")


def test_power_events_upsert_per_run_and_readonly_can_read_them(
    writer_conn: psycopg.Connection[Any],
) -> None:
    run = unique("it-power")
    t = datetime(2013, 12, 2, 9, 0, tzinfo=UTC)
    events = [
        PowerEvent("PWR-1", "SITE-1", t),
        PowerEvent("PWR-2", "SITE-2", t, PowerKind.ON_BATTERY),
    ]
    with writer_conn.transaction(force_rollback=True):
        inj.write_power_events(writer_conn, run, events)
        inj.write_power_events(writer_conn, run, events)  # re-run: upsert, no duplicates
        rows = writer_conn.execute(
            "SELECT event_id, site_id, kind FROM power_events WHERE replay_run_id = %s ORDER BY 1",
            (run,),
        ).fetchall()
    assert rows == [("PWR-1", "SITE-1", "dying_gasp"), ("PWR-2", "SITE-2", "on_battery")]
    with settings_for(Role.READONLY).connect() as conn:  # the correlator and agent read them
        conn.execute("SELECT count(*) FROM power_events")
