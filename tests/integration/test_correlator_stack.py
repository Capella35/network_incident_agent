"""`correlation.service.PgStore` against the running Postgres (milestone 3, step 7): the fixed
queries return what `Correlator` needs (typed evidence, even for an all-gap window), and
incidents, their alarms and heartbeats are stored once. Writes are rolled back."""

from __future__ import annotations

from dataclasses import replace
from datetime import timedelta
from typing import Any

import psycopg
import pytest

from classification.label import Label, Labeled
from common.alarms import AlarmMessage
from common.reports import FieldReport
from common.telemetry import MODELED_FIELDS, TRAFFIC_FIELDS
from correlation import evidence
from correlation import service as svc
from correlation.config import correlator_version
from correlation.group import group
from correlation.pipeline import Correlated
from correlation.rank import EvidenceWindow, Inputs, rank
from producer import topology
from producer.reports import write_field_reports
from producer.sink import PgWriter
from streaming import features, job
from tests.correlation.conftest import SETTINGS
from tests.factories import INDEX, alarm_message, flat_baseline, telemetry_message
from tests.integration.conftest import unique

pytestmark = pytest.mark.integration


def _store_alarms(conn: psycopg.Connection[Any], new: list[AlarmMessage]) -> None:
    """As the detector job stores them (its own writer and heartbeat)."""
    beat = job.Heartbeat(unique("job"), 0, "detector/1", 0, 0, len(new), None)
    job.PgStore(conn).commit(new, beat)


def test_evidence_rows_are_typed_even_for_an_all_gap_window(
    writer_conn: psycopg.Connection[Any],
) -> None:
    run = unique("corr")
    gap = telemetry_message(run=run).model_copy(
        update={
            "data_gap": True,
            **dict.fromkeys(TRAFFIC_FIELDS, 0.0),
            **dict.fromkeys(MODELED_FIELDS, None),
        }
    )
    with writer_conn.transaction(force_rollback=True):
        assert PgWriter(writer_conn).upsert([gap]) == []
        store = svc.PgStore(writer_conn, writer_conn)
        window = EvidenceWindow(
            ("CELL-1-1",), gap.interval_start, gap.interval_start, gap.interval_start
        )
        rows = store.evidence_rows(run, window)
        assert rows.height == 1 and str(rows["load_ratio"].dtype) == "Float64"
        cfg = features.load_config()
        ev = evidence.frame(rows, flat_baseline(["CELL-1-1"]), cfg)  # raised on Null dtype before
        assert ev["traffic_ratio"].to_list() == [None]
        assert store.last_interval(run) == gap.interval_start
        assert store.changes(run) == ()


def test_unwritten_write_and_heartbeat_round_trip(writer_conn: psycopg.Connection[Any]) -> None:
    run = unique("corr")
    at = telemetry_message().interval_start
    alarms = [
        alarm_message(run=run, at=at + i * timedelta(minutes=10), cell_id="CELL-1-1")
        for i in range(2)
    ]
    version = correlator_version(SETTINGS)
    with writer_conn.transaction(force_rollback=True):
        _store_alarms(writer_conn, alarms)
        store = svc.PgStore(writer_conn, writer_conn)
        assert run in store.open_runs(version)
        assert store.stored_ids([alarms[0].alarm_id, "ALM-not-stored"]) == {alarms[0].alarm_id}
        stored, written = store.unwritten(run, version)
        assert sorted(a.alarm_id for a in stored) == sorted(a.alarm_id for a in alarms)
        assert written == set()
        (inc,) = group(stored, INDEX, settings=SETTINGS, until=at + timedelta(hours=3))
        ev = evidence.frame(
            store.evidence_rows(run, EvidenceWindow(("CELL-1-1",), at, at, at)),
            flat_baseline(["CELL-1-1"]),
            features.load_config(),
        )
        ranking = rank(inc, stored, Inputs(INDEX, ev, (), SETTINGS))
        label = Label(
            "site_power", "major", "field_ops", 0.875, ("a note",), "classifier/4", "classifier"
        )
        written = Labeled(Correlated(inc, ranking), "power gone at the site", label)
        store.write([written])
        store.write([written])  # a re-run: stored once
        stored_label = writer_conn.execute(
            "SELECT reported_description, fault_category, severity, owning_team, "
            "classifier_confidence, label_violations, classifier_model_version, label_source "
            "FROM incidents WHERE incident_id = %s",
            (inc.incident_id,),
        ).fetchone()
        assert Label.of_row(stored_label[1:]) == label
        assert stored_label[0] == written.reported_description
        bare = replace(inc, incident_id=unique("INC-unlabeled"), alarm_ids=())
        store.write([Labeled(Correlated(bare, ranking), None, None)])  # no classifier
        unlabeled = writer_conn.execute(
            "SELECT reported_description, fault_category, label_violations, "
            "classifier_model_version FROM incidents WHERE incident_id = %s",
            (bare.incident_id,),
        ).fetchone()
        assert unlabeled == (None, None, [], None)
        n = writer_conn.execute(
            "SELECT count(*) FROM incident_alarms WHERE incident_id = %s", (inc.incident_id,)
        ).fetchone()
        assert n == (2,)
        assert store.unwritten(run, version) == ([], {a.alarm_id for a in alarms})
        assert run not in store.open_runs(version)
        beat = svc.Heartbeat(unique("job"), 0, version, 2, 1, 0)
        store.heartbeat(beat)
        store.heartbeat(beat)
        n = writer_conn.execute(
            "SELECT count(*) FROM correlator_heartbeats WHERE job_id = %s", (beat.job_id,)
        ).fetchone()
        assert n == (1,)


def test_field_reports_are_read_for_their_run(writer_conn: psycopg.Connection[Any]) -> None:
    run, at = unique("corr"), telemetry_message().interval_start
    report = FieldReport("RPT-1", "SITE-1", at, "power gone at the site")
    with writer_conn.transaction(force_rollback=True):
        write_field_reports(writer_conn, run, [report])
        write_field_reports(writer_conn, unique("other"), [report])
        assert svc.PgStore(writer_conn, writer_conn).reports(run) == (report,)


def test_the_topology_loads_from_postgres(writer_conn: psycopg.Connection[Any]) -> None:
    index = topology.index_from_db(writer_conn)
    assert index.of_type(index.cell_type)  # `make db-topology` ran
    assert index.links  # milestone 10: the mesh, not the tree
