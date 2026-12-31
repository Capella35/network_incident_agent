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


def _live(path: str, messages: Sequence[AlarmMessage] = ALARMS) -> list[ls.Written]:
    cfg = ls.live_configs()[path]
    return ls.live(messages, _store(), _make, cfg=cfg, start=t(0), end=END)


def test_a_fast_replay_writes_one_incident() -> None:
    (one,) = ls.fast(ALARMS, _store(), _make)
    assert len(one.incident.alarm_ids) == len(ALARMS)


def test_as_shipped_every_interval_is_its_own_incident_at_once() -> None:
    written = _live(ls.SHIPPED)
    assert [len(w.correlated.incident.alarm_ids) for w in written] == [1, 1, 1, 1]
    assert written[0].delay_from - t(0) < INTERVAL


def test_without_the_quiet_rule_one_incident_waits_until_it_is_settled() -> None:
    (one,) = _live("live, no quiet rule, no lateness margin", [*ALARMS, alarm("CELL-1-1", 19)])[:1]
    assert len(one.correlated.incident.alarm_ids) == len(ALARMS)
    # Data time moves only with alarms, so it is the next one that settles it.
    assert one.delay_from >= t(19)


def test_the_store_shows_only_what_has_arrived() -> None:
    store = _store()
    store.at = t(2)
    window = ls.EvidenceWindow(("CELL-1-1",), start=t(0), end=t(5), span_start=t(0))
    assert store.evidence_rows("r", window)["interval_start"].max() == t(2)


def test_a_split_fault_is_counted_once_with_its_first_incident() -> None:
    f = replace(fault("F1", "cell_outage", ("CELL-1-1",), 0, 4), onset=t(0), end=t(4))
    offline = ls.fast(ALARMS, _store(), _make)
    assert ls.single_faults(offline, [f]) == {"F1"}
    got = ls.tally(_live(ls.SHIPPED), [f], {"F1"})
    assert (got.incidents, got.false, got.single, got.several) == (4, 0, 1, 1)
    assert len(got.delays) == 1 and got.delays[0] == pytest.approx(0.0, abs=0.2)
    assert ls.alarm_delays(ALARMS, [f]) == (0.0,)
