"""`correlation.service` without Kafka or Postgres: a fake `Store`, a fake consumer, a fixed
clock (milestone 3, step 7). Alarms and `t(i)`: `tests/correlation/conftest.py`."""

from __future__ import annotations

from collections.abc import Iterable, Sequence
from dataclasses import dataclass, field, replace
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import mlflow
import polars as pl
import pytest
from mlflow import MlflowClient
from mlflow.pyfunc.model import PythonModel

from classification.label import Labeled, Labeler, label
from classification.model import ClassifierModel
from common.alarms import AlarmMessage
from common.changes import ChangeEvent
from common.power import PowerEvent
from common.reports import FieldReport
from common.telemetry import INTERVAL, ROW_SCHEMA, TRAFFIC_FIELDS
from correlation import evidence
from correlation import service as svc
from correlation.pipeline import correlate
from correlation.rank import EvidenceWindow, Inputs
from models import tracking
from streaming import features
from tests.classification.conftest import PARAMS, fitted, frame, row
from tests.correlation.conftest import SETTINGS, alarm, t
from tests.factories import INDEX, flat_baseline
from tests.fakes import FakeConsumer, FakeKafkaMessage

CFG = svc.ServiceConfig(
    lateness_intervals=10,
    idle_flush_seconds=60,
    evidence_wait_seconds=300,
    batch_size=50,
    poll_timeout_seconds=0.1,
)
CELLS = INDEX.of_type(INDEX.cell_type)
SPEC = features.Spec(features.load_config(), flat_baseline(CELLS, mean=3.0))


def rows(
    start: datetime, end: datetime, cells: Sequence[str] = CELLS, *, down: Sequence[str] = ()
) -> pl.DataFrame:
    """One telemetry row per cell and interval in [start, end] (`ROW_SCHEMA`): ordinary, or
    without traffic for the cells `down`."""
    times = [start + k * INTERVAL for k in range((end - start) // INTERVAL + 1)]
    data = [
        {
            "cell_id": c,
            "site_id": INDEX.parent(c),
            "interval_start": at,
            **dict.fromkeys(TRAFFIC_FIELDS, 0.0 if c in down else 5.0),
            "data_gap": False,
            "load_ratio": 0.3,
            "latency_ms": 25.0,
            "drop_rate": 0.002,
        }
        for c in cells
        for at in times
    ]
    return pl.DataFrame(data, schema=ROW_SCHEMA)


@dataclass
class FakeStore:
    alarms: list[AlarmMessage] = field(default_factory=list)  # Postgres `alarms`
    written: list[Labeled] = field(default_factory=list)
    beats: list[svc.Heartbeat] = field(default_factory=list)
    busy_at: datetime | None = None
    last: datetime | None = None
    down: tuple[str, ...] = ()  # cells without traffic
    lagging: bool = False  # the sink has not stored the latest row yet
    lagging_cells: set[str] = field(default_factory=set)  # ... of these cells only
    unstored: set[str] = field(default_factory=set)  # consumed, not yet in Postgres `alarms`
    events: list[str] = field(default_factory=list)
    field_reports: list[FieldReport] = field(default_factory=list)
    power_events: list[PowerEvent] = field(default_factory=list)

    def _done(self) -> set[str]:
        return {a for w in self.written for a in w.correlated.incident.alarm_ids}

    def open_runs(self, version: str) -> list[str]:
        return sorted({a.replay_run_id for a in self.alarms if a.alarm_id not in self._done()})

    def unwritten(self, run: str, version: str) -> tuple[list[AlarmMessage], set[str]]:
        mine = [a for a in self.alarms if a.replay_run_id == run]
        return [a for a in mine if a.alarm_id not in self._done()], self._done()

    def stored_ids(self, alarm_ids: Iterable[str]) -> set[str]:
        return set(alarm_ids) - self.unstored

    def evidence_rows(self, run: str, window: EvidenceWindow) -> pl.DataFrame:
        got = rows(window.start, window.end, window.cells, down=self.down)
        if self.lagging:
            return got.head(got.height - 1)
        late = pl.col("cell_id").is_in(list(self.lagging_cells)) & (
            pl.col("interval_start") == window.end
        )
        return got.filter(~late)

    def changes(self, run: str) -> tuple[ChangeEvent, ...]:
        return ()

    def power(self, run: str) -> tuple[PowerEvent, ...]:
        return tuple(self.power_events)

    def reports(self, run: str) -> tuple[FieldReport, ...]:
        return tuple(self.field_reports)

    def last_interval(self, run: str) -> datetime | None:
        return self.last

    def detector_busy_at(self) -> datetime | None:
        return self.busy_at

    def write(self, written: Sequence[Labeled]) -> None:
        self.events.append("write")
        self.written += written

    def heartbeat(self, beat: svc.Heartbeat) -> None:
        self.beats.append(beat)


class Clock:
    def __init__(self) -> None:
        self.now = datetime(2026, 11, 29, 12, 0, tzinfo=UTC)

    def __call__(self) -> datetime:
        return self.now

    def advance(self, seconds: float) -> None:
        self.now += timedelta(seconds=seconds)


def _correlator(store: FakeStore, clock: Clock, labeler: Labeler | None = None) -> svc.Correlator:
    return svc.Correlator(
        store, INDEX, lambda _d: SPEC, settings=SETTINGS, labeler=labeler, clock=clock
    )


def _labeler() -> Labeler:
    return Labeler(fitted(replace(PARAMS, no_fault_below=0.0)), "classifier/9")


def test_an_incident_is_written_once_settled_at_the_watermark() -> None:
    store, clock = FakeStore(), Clock()
    c = _correlator(store, clock)
    c.add([alarm("CELL-1-1", i) for i in range(3)])
    store.busy_at = clock()  # the detector is busy: the run is not finished
    assert c.due(CFG) == []  # latest t(2) - 10 intervals: nothing settled yet
    c.add([alarm("CELL-3-1", 20)])  # watermark t(10): the first incident ended t(2), settle 6
    (w,) = c.due(CFG)
    assert w.correlated.incident.affected_cells == ("CELL-1-1",) and w.correlated.incident.settled
    assert c.pending() == 1  # the CELL-3-1 alarm waits
    assert c.due(CFG) == []  # written once


def test_the_run_s_power_events_reach_the_ranking(monkeypatch: pytest.MonkeyPatch) -> None:
    store, clock = FakeStore(), Clock()
    store.power_events = [PowerEvent("PWR-1", "SITE-1", t(0))]
    seen: list[tuple[PowerEvent, ...]] = []
    real = svc.split

    def spy(inc: Any, members: Any, inputs: Inputs) -> Any:
        seen.append(inputs.power)
        return real(inc, members, inputs)

    monkeypatch.setattr(svc, "split", spy)
    c = _correlator(store, clock)
    c.add([alarm("CELL-1-1", i) for i in range(3)])
    c.add([alarm("CELL-3-1", 20)])
    assert c.due(CFG) and seen == [tuple(store.power_events)]


def test_a_quiet_run_is_finished_and_a_later_alarm_starts_a_new_incident() -> None:
    store, clock = FakeStore(), Clock()
    c = _correlator(store, clock)
    c.add([alarm("CELL-1-1", 0), alarm("CELL-3-1", 9)])
    store.last = t(12)  # telemetry reached t(12): the t(9) incident is not settled there
    clock.advance(61)
    finished = c.due(CFG)
    incidents = [w.correlated.incident for w in finished]
    assert [(i.affected_cells, i.settled) for i in incidents] == [
        (("CELL-1-1",), True),
        (("CELL-3-1",), False),  # written anyway: the run is finished
    ]
    assert c.pending() == 0
    assert c.due(CFG) == []
    c.add([alarm("CELL-3-1", 10)])  # resumed: never regroups a written incident
    clock.advance(61)
    (again,) = c.due(CFG)
    assert again.correlated.incident.alarm_ids == (alarm("CELL-3-1", 10).alarm_id,)
    assert again.correlated.incident.incident_id != incidents[1].incident_id


def test_an_incident_waits_for_its_evidence_then_records_the_gap() -> None:
    store, clock = FakeStore(), Clock()
    c = _correlator(store, clock)
    c.add([alarm("CELL-1-1", 0)])
    store.last, store.lagging = t(1), True  # the sink has not stored every row yet
    clock.advance(61)
    assert c.due(CFG) == []
    assert c.pending() == 1
    clock.advance(CFG.evidence_wait_seconds)  # it never comes
    (w,) = c.due(CFG)
    assert w.correlated.ranking.violations[-1].startswith("evidence incomplete: 1 telemetry rows")


def test_a_complete_incident_is_not_held_back_by_an_incomplete_one() -> None:
    store, clock = FakeStore(), Clock()
    c = _correlator(store, clock)
    c.add([alarm("CELL-1-1", 0), alarm("CELL-3-1", 0)])  # under AGG-1 and AGG-2
    store.last, store.lagging_cells = t(1), {"CELL-3-1"}  # only AGG-2's evidence is late
    clock.advance(61)
    (w,) = c.due(CFG)
    assert w.correlated.incident.aggregation_nodes == ("AGG-1",)
    assert c.pending() == 1  # the AGG-2 incident waits


def test_no_finish_while_the_detector_is_busy() -> None:
    store, clock = FakeStore(), Clock()
    c = _correlator(store, clock)
    c.add([alarm("CELL-1-1", 0)])
    clock.advance(61)
    store.busy_at = clock() - timedelta(seconds=5)
    assert c.due(CFG) == []


def test_a_restart_rebuilds_every_open_run_and_drops_written_alarms() -> None:
    store, clock = FakeStore(), Clock()
    first = [alarm("CELL-1-1", i) for i in range(2)]
    other = [alarm("CELL-3-1", 0, run="run-2")]
    store.alarms = [*first, *other]
    c = _correlator(store, clock)
    assert c.rebuild() == 3  # both runs, without waiting for a message
    clock.advance(61)
    store.written = c.due(CFG)
    assert len(store.written) == 2
    restarted = _correlator(store, Clock())
    assert restarted.rebuild() == 0  # nothing open any more
    assert restarted.add([*first, *other]) == 0  # redelivered: all already written


def test_streamed_incidents_equal_the_offline_correlation_of_the_same_alarms() -> None:
    """Grouping, ranking, report text and labels (M4 Step 5): the streamed incidents, each
    with its own evidence rows, equal the offline ones labeled through
    `classification.label.label`."""
    cells_at = [
        ("CELL-1-1", 0),
        ("CELL-1-2", 1),
        ("CELL-3-1", 3),
        ("CELL-1-1", 30),
        ("CELL-2-1", 31),
    ]
    batch = [alarm(cell, i) for cell, i in cells_at]
    report = FieldReport("RPT-1", INDEX.parent("CELL-1-1"), t(1), "site down since morning")
    store, clock, labeler = FakeStore(field_reports=[report]), Clock(), _labeler()
    c = _correlator(store, clock, labeler)
    for a in reversed(batch):  # out of order, one at a time
        c.add([a])
    store.last = t(40)
    clock.advance(61)
    streamed = c.due(CFG)
    everything = evidence.frame(rows(t(-20), t(40)), SPEC.reference, SPEC.config)
    inputs = Inputs(INDEX, everything, (), SETTINGS, ())
    offline = correlate(batch, inputs, until=t(40))
    assert [w.correlated for w in streamed] == offline  # the same incidents and rankings
    assert streamed == label([(o, inputs) for o in offline], [report], labeler)
    assert [w.reported_description for w in streamed] == [report.text, None, None]
    versions = {None if w.label is None else w.label.classifier_version for w in streamed}
    assert versions == {"classifier/9"}


def test_an_incident_with_two_causes_is_streamed_as_offline_splits_it() -> None:
    batch = [alarm("CELL-1-1", 0), alarm("CELL-2-1", 1), alarm("CELL-1-1", 2)]
    down = ("CELL-1-1", "CELL-2-1")
    store, clock = FakeStore(down=down, last=t(40)), Clock()
    c = _correlator(store, clock, _labeler())
    c.add(batch)
    clock.advance(61)
    streamed = c.due(CFG)
    everything = evidence.frame(rows(t(-20), t(40), down=down), SPEC.reference, SPEC.config)
    offline = correlate(batch, Inputs(INDEX, everything, (), SETTINGS, ()), until=t(40))
    assert [w.correlated for w in streamed] == offline
    assert {w.correlated.incident.affected_cells for w in streamed} == {(d,) for d in down}
    assert all(w.label is not None for w in streamed)  # each labeled on its own
    assert c.pending() == 0 and c.due(CFG) == []  # every alarm is in a written incident


def test_a_gap_in_the_evidence_is_noted_on_every_part() -> None:
    store, clock = FakeStore(down=("CELL-1-1", "CELL-2-1"), last=t(1)), Clock()
    store.lagging_cells = {"CELL-1-2"}
    c = _correlator(store, clock)
    c.add([alarm("CELL-1-1", 0), alarm("CELL-2-1", 1)])
    clock.advance(61)
    assert c.due(CFG) == []
    clock.advance(CFG.evidence_wait_seconds)
    notes = [w.correlated.ranking.violations[-1] for w in c.due(CFG)]
    assert len(notes) == 2 and all(n.startswith("evidence incomplete: 1 ") for n in notes)


def test_without_a_classifier_incidents_are_written_unlabeled() -> None:
    store, clock = FakeStore(), Clock()
    c = _correlator(store, clock)
    c.add([alarm("CELL-1-1", 0)])
    store.last = t(1)
    clock.advance(61)
    (w,) = c.due(CFG)
    assert (w.label, w.reported_description) == (None, None)


def test_serve_writes_beats_then_commits() -> None:
    store, clock = FakeStore(), Clock()
    c = _correlator(store, clock)
    msgs = [FakeKafkaMessage(value_=alarm("CELL-1-1", i).to_json()) for i in range(2)]
    consumer = FakeConsumer([msgs, [FakeKafkaMessage(value_=b"{not json")]])
    store.events = consumer.events  # one timeline for writes and commits
    store.last = t(1)

    def stop() -> bool:  # after the first batch the run is quiet: the next poll finishes it
        clock.advance(61)
        return len(store.beats) >= 2

    assert svc.serve(consumer, c, CFG, stop=stop) == 2
    assert [(b.alarms_read, b.incidents_written) for b in store.beats] == [(2, 0), (0, 1)]
    assert consumer.events == ["commit", "write", "commit", "close"]


def test_the_commit_waits_until_postgres_holds_the_consumed_alarms() -> None:
    store, clock = FakeStore(), Clock()
    c = _correlator(store, clock)
    a = alarm("CELL-1-1", 0)
    store.unstored = {a.alarm_id}  # the detector sent it but has not stored it yet
    consumer = FakeConsumer([[FakeKafkaMessage(value_=a.to_json())], []])
    polls = iter([False, False, True])
    calls = 0

    def stop() -> bool:
        nonlocal calls
        calls += 1
        if calls > 1:
            store.unstored = set()  # stored by the second poll
        return next(polls)

    store.busy_at = clock()  # keep the run open
    assert svc.serve(consumer, c, CFG, stop=stop) == 2
    assert consumer.events == ["commit", "close"]  # one commit, on the poll after it was stored
    # the second beat comes with that commit, after the alarm was stored (dead-correlator alert)
    assert [b.alarms_read for b in store.beats] == [1, 0]


def test_a_beat_follows_each_stored_alarm_even_if_another_is_never_stored() -> None:
    store, clock = FakeStore(), Clock()
    c = _correlator(store, clock)
    a, b = alarm("CELL-1-1", 0), alarm("CELL-1-1", 1)
    store.unstored = {a.alarm_id, b.alarm_id}
    consumer = FakeConsumer([[FakeKafkaMessage(value_=m.to_json()) for m in (a, b)], [], []])
    polls = iter([False, False, False, True])
    calls = 0

    def stop() -> bool:
        nonlocal calls
        calls += 1
        if calls > 1:
            store.unstored = {b.alarm_id}  # `a` stored after the first poll, `b` never
        return next(polls)

    store.busy_at = clock()  # keep the run open
    assert svc.serve(consumer, c, CFG, stop=stop) == 2  # the batch, then `a` confirmed
    assert consumer.events == ["close"]  # never committed: `b` is not in Postgres


def test_invalid_messages_are_skipped() -> None:
    good = alarm("CELL-1-1", 0)
    batch = [
        FakeKafkaMessage(value_=b"{}"),
        FakeKafkaMessage(value_=good.to_json()),
        FakeKafkaMessage(value_=None),
        FakeKafkaMessage(value_=good.to_json(), error_="broker error"),
    ]
    assert svc.parse(batch) == [good]


def test_the_shipped_service_config_loads() -> None:
    assert svc.load_service_config().lateness_intervals >= 1


class NotAClassifier(PythonModel):
    def predict(self, context: Any, model_input: list[str], params: Any = None) -> list[str]:
        return model_input


def _register(model: PythonModel) -> str:
    """Log `model` and register it as the classifier's champion; returns its version."""
    with mlflow.start_run():
        uri = tracking.log_pyfunc(model, packages=("common", "classification"))
    current = tracking.champion(MlflowClient(), tracking.CLASSIFIER)
    replaces = None if current is None else str(current.version)
    return tracking.register(MlflowClient(), tracking.CLASSIFIER, uri, {}, replaces=replaces)


def test_the_champion_classifier_is_loaded_pinned_or_none(
    local_mlflow: None, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(svc, "MODEL_CACHE", str(tmp_path / "cache"))
    client = MlflowClient()
    assert svc._champion_labeler(client) is None  # none registered: written unlabeled
    version = _register(ClassifierModel(fitted()))
    labeler = svc._champion_labeler(client)
    assert labeler is not None and labeler.version == f"classifier/{version}"
    rows = frame([row("I", "backhaul")])
    assert labeler.classifier.predict(rows).equals(fitted().predict(rows))
    other = _register(NotAClassifier())
    with pytest.raises(ValueError, match="not a fault classifier"):
        svc.load_labeler(client, other, cache=tmp_path / "cache")
