"""One fault alarming for four intervals, on the real correlator with a fake clock."""

from __future__ import annotations

from collections.abc import Callable, Sequence
from dataclasses import replace
from datetime import datetime, timedelta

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
    return ls.MemoryStore(rows(t(-10), END, down=("CELL-1-1",)), (), (), (), END)


def _make(store: ls.MemoryStore, clock: Callable[[], datetime]) -> Correlator:
    return Correlator(store, INDEX, lambda _v: SPEC, settings=SETTINGS, clock=clock)


def _live(messages: Sequence[AlarmMessage] = ALARMS) -> ls.Lived:
    return ls.live(messages, _store(), _make, start=t(0), end=END)


def test_a_fast_replay_writes_one_incident() -> None:
    (one,) = ls.fast(ALARMS, _store(), _make)
    assert len(one.correlated.incident.alarm_ids) == len(ALARMS)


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
    assert ls.single_faults([w.correlated for w in offline], [f]) == {"F1"}
    got = ls.tally_live(_live(), offline, [f], {"F1"})
    assert (got.incidents, got.false, got.single, got.several) == (1, 0, 1, 0)
    assert (got.shown, got.withdrawn, got.differ) == (1, 0, 0)
    assert len(got.delays) == 1 and got.delays[0] == pytest.approx(0.0, abs=0.2)


def test_a_fault_that_joins_an_open_incident_is_timed_when_it_joins() -> None:
    f = replace(fault("F2", "cell_outage", ("CELL-1-2",), 0, 2), onset=t(2), end=t(4))
    messages = [*ALARMS, alarm("CELL-1-2", 2)]
    offline = ls.fast(messages, _store(), _make)
    got = ls.tally_live(_live(messages), offline, [f], set())
    assert len(got.delays) == 1 and got.delays[0] == pytest.approx(0.0, abs=0.2)


def test_an_incident_unlike_the_offline_one_is_counted() -> None:
    offline = ls.fast(ALARMS[:3], _store(), _make)
    assert ls.tally_live(_live(), offline, [], set()).differ == 1


@pytest.mark.parametrize(("minutes", "alarms", "further"), [(0, 1, 1), (20, 3, 1), (120, 4, 0)])
def test_an_approved_incident_stays_and_its_later_alarms_open_another(
    minutes: int, alarms: int, further: int
) -> None:
    f = replace(fault("F1", "cell_outage", ("CELL-1-1",), 0, 4), onset=t(0), end=t(4))
    offline = ls.fast(ALARMS, _store(), _make)
    operator = ls.Operator(timedelta(minutes=minutes), ls.origins(ls.by_id(offline)))
    lived = ls.live(ALARMS, _store(), _make, start=t(0), end=END, operator=operator)
    got = ls.approvals(lived, offline, [f], {"F1"})
    assert (got.alarms, got.changed) == ((alarms,), 0)
    assert (got.split, got.further, got.same_root, got.several) == (further,) * 4
    assert (got.compared, got.differ) == (0, 0)  # the one fault is touched
    assert (got.left, got.linked, got.links) == (further,) * 3


def test_a_change_to_an_approved_incident_is_counted() -> None:
    offline = ls.fast(ALARMS, _store(), _make)
    early = ls.fast(ALARMS[:2], _store(), _make)
    changed = ls.Lived([], offline, set(), ls.by_id(early))
    assert ls.approvals(changed, offline, [], set()).changed == 1


def test_a_link_to_another_fault_s_incident_is_wrong() -> None:
    offline = ls.fast([alarm("CELL-1-1", 0), alarm("CELL-3-1", 9)], _store(), _make)
    acted, other = offline
    i = acted.correlated.incident.incident_id
    named = replace(other, correlated=replace(other.correlated, continues=i))
    got = ls.approvals(ls.Lived([], [acted, named], set(), {i: acted}), offline, [], set())
    assert (got.left, got.linked, got.links) == (0, 0, 1)


def test_the_approval_table_survives_no_approval() -> None:
    text = ls.render_approvals(
        {(0, False): ls.Approvals(), (30, True): ls.Approvals((2, 4), 0, 1, 1, 1)}, ls.Tally()
    )
    assert "| 0 | 0 |" in text and "| 30 (half of them) | 2 | 3 [2, 4] | 0 | 1/2 (50.0%) |" in text


def test_half_an_operator_leaves_the_odd_incidents_alone() -> None:
    offline = ls.by_id(ls.fast(ALARMS, _store(), _make))
    for digit, approved in (("2", 1), ("3", 0)):
        origin = {a: f"INC-{digit}" for a in ls.origins(offline)}
        operator = ls.Operator(timedelta(0), origin, half=True)
        lived = ls.live(ALARMS, _store(), _make, start=t(0), end=END, operator=operator)
        assert len(lived.approved) == approved


def test_an_unapproved_incident_that_took_in_leftovers_is_counted() -> None:
    def merged(a: list[AlarmMessage]) -> ls.Labeled:
        (one,) = ls.fast(a, _store(), _make)
        return one

    acted, neighbour = merged(ALARMS[:1]), merged(ALARMS[2:3])
    offline = [merged(ALARMS[:2]), neighbour]
    lived = ls.Lived([], [acted, merged(ALARMS[1:3])], set(), ls.by_id([acted]))
    got = ls.approvals(lived, offline, [], set())
    assert (got.compared, got.differ) == (1, 1)


@pytest.mark.parametrize(
    ("skip", "seeds"), [("0", [None, 900001, 900002]), ("24", [900025, 900026])]
)
def test_skip_leaves_out_the_schedules_already_measured(
    monkeypatch: pytest.MonkeyPatch, skip: str, seeds: list[int | None]
) -> None:
    asked: list[int | None] = []

    def run(_data: object, got: Sequence[int | None], _workers: int) -> str:
        asked.extend(got)
        return ""

    monkeypatch.setattr(ls, "run", run)
    assert ls.main(["--schedules", "2", "--skip", skip]) == 0
    assert asked == seeds
