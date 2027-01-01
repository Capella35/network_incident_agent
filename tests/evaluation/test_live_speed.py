"""One fault alarming for four intervals, on the real correlator with a fake clock."""

from __future__ import annotations

from collections.abc import Callable, Sequence
from dataclasses import replace
from datetime import datetime

import pytest

from common.alarms import AlarmMessage
from common.telemetry import INTERVAL
from correlation.service import Correlator
from evaluation import live_speed as ls
from tests.correlation.conftest import SETTINGS, alarm, t
from tests.correlation.test_service import SPEC, rows
from tests.evaluation.conftest import fault
from tests.factories import INDEX

ALARMS = [alarm("CELL-1-1", i) for i in range(4)]
END = t(20)


def _store() -> ls.MemoryStore:
    return ls.MemoryStore(rows(t(-10), END, down=("CELL-1-1",)), (), (), END)


def _make(store: ls.MemoryStore, clock: Callable[[], datetime]) -> Correlator:
    return Correlator(store, INDEX, lambda _v: SPEC, settings=SETTINGS, clock=clock)


def _live(messages: Sequence[AlarmMessage] = ALARMS) -> ls.Lived:
    return ls.live(messages, _store(), _make, start=t(0), end=END)


def test_a_fast_replay_writes_one_incident() -> None:
    (one,) = ls.fast(ALARMS, _store(), _make)
    assert len(one.incident.alarm_ids) == len(ALARMS)


def test_an_incident_is_shown_at_its_first_alarm_and_ends_as_offline() -> None:
    lived = _live()
    first, *_ = lived.shown
    assert len(first.correlated.incident.alarm_ids) == 1
    assert first.delay_from - t(0) < INTERVAL
    assert lived.final == ls.fast(ALARMS, _store(), _make)
    assert lived.withdrawn == set()


def test_the_store_shows_only_what_has_arrived() -> None:
    store = _store()
    store.at = t(2)
    window = ls.EvidenceWindow(("CELL-1-1",), start=t(0), end=t(5), span_start=t(0))
    assert store.evidence_rows("r", window)["interval_start"].max() == t(2)


def test_a_fault_is_counted_on_its_final_incident_and_timed_on_the_first() -> None:
    f = replace(fault("F1", "cell_outage", ("CELL-1-1",), 0, 4), onset=t(0), end=t(4))
    offline = ls.fast(ALARMS, _store(), _make)
    assert ls.single_faults(offline, [f]) == {"F1"}
    got = ls.tally_live(_live(), offline, [f], {"F1"})
    assert (got.incidents, got.false, got.single, got.several) == (1, 0, 1, 0)
    assert (got.shown, got.withdrawn, got.differ) == (1, 0, 0)
    assert len(got.delays) == 1 and got.delays[0] == pytest.approx(0.0, abs=0.2)
    assert ls.alarm_delays(ALARMS, [f]) == (0.0,)


def test_a_fault_that_joins_an_open_incident_is_timed_when_it_joins() -> None:
    f = replace(fault("F2", "cell_outage", ("CELL-1-2",), 0, 2), onset=t(2), end=t(4))
    messages = [*ALARMS, alarm("CELL-1-2", 2)]
    offline = ls.fast(messages, _store(), _make)
    got = ls.tally_live(_live(messages), offline, [f], set())
    assert len(got.delays) == 1 and got.delays[0] == pytest.approx(0.0, abs=0.2)


def test_an_incident_unlike_the_offline_one_is_counted() -> None:
    offline = ls.fast(ALARMS[:3], _store(), _make)
    assert ls.tally_live(_live(), offline, [], set()).differ == 1
