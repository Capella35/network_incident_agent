"""What `evaluation.live_check` concludes from the versions it sees, without the stack."""

from __future__ import annotations

import threading
from contextlib import nullcontext
from dataclasses import replace
from datetime import UTC, date, datetime, timedelta
from types import SimpleNamespace
from typing import Any

import psycopg
import pytest

from evaluation import correlate_check as cc
from evaluation import detect_check
from evaluation import live_check as lc

T0 = datetime(2027, 1, 1, 9, 0, tzinfo=UTC)
DAY = date(2013, 12, 6)


def row(i: str, *alarms: str, at: int = 0, **over: Any) -> dict[str, Any]:
    return {
        "incident_id": i,
        "stored_at": T0 + timedelta(seconds=at),
        "opened_at": T0,
        "root_node_id": "SITE-1",
        "fault_category": None,
        "withdrawn": False,
        "acted_at": None,
        "alarm_ids": list(alarms),
        **over,
    }


def test_a_version_is_kept_once_however_often_it_is_read() -> None:
    w = lc.Watch()
    for rows in ([row("I", "a")], [row("I", "a")], [row("I", "a", "b", at=100)]):
        w.see(rows)
    assert [len(v.alarm_ids) for v in w.versions["I"]] == [1, 2]


ACTED = T0 + timedelta(seconds=10)


@pytest.mark.parametrize(
    "later",
    [
        row("I", "a", "b", acted_at=ACTED),  # other alarms, whatever `stored_at` says
        row("I", at=100, withdrawn=True, acted_at=ACTED),
    ],
)
def test_a_change_after_a_human_acted_fails_the_check(later: dict[str, Any]) -> None:
    w = lc.Watch()
    w.see([row("I", "a", acted_at=ACTED)])
    assert w.decided and not w.changed_after
    w.see([later])
    assert w.changed_after == {"I"}


@pytest.mark.parametrize("withdrawn", [False, True])
def test_a_change_before_the_first_look_after_the_action_counts(withdrawn: bool) -> None:
    w = lc.Watch()
    w.see([row("I", "a")])
    w.see([row("I", "a", "b", at=100, withdrawn=withdrawn, acted_at=ACTED)])
    assert set(w.decided) == w.changed_after == {"I"}


def _report(w: lc.Watch, differences: list[str]) -> lc.Report:
    parity = cc.Report(DAY, "run-1", 3, 2, 2, "classifier/7", differences)
    return lc.Report(parity, 2, 0, w, [70.0, 90.0], 100.0)


def test_the_report_says_when_no_human_acted() -> None:
    w = lc.Watch()
    w.see([row("I", "a")])
    text = lc.render(_report(w, []))
    assert "PASSED" in text and "NOT checked" in text and "median 80 s, longest 90 s" in text
    assert "FAILED" in lc.render(_report(w, ["only offline: M"]))
    assert "FAILED" in lc.render(replace(_report(w, []), neighbors=1))


def _watch(monkeypatch: pytest.MonkeyPatch, answers: list[Any], stop_after: int) -> lc.Watch:
    """`lc.watch` given `answers` (rows, or an error) read by read; stopped after some reads."""
    stop = threading.Event()
    reads = iter(answers)
    left = [stop_after]

    def read(*_a: Any) -> Any:
        left[0] -= 1
        if left[0] == 0:
            stop.set()
        got = next(reads)
        if isinstance(got, Exception):
            raise got
        return got

    monkeypatch.setattr(lc, "dict_rows", read)
    monkeypatch.setattr(lc, "POLL_S", 0.0)
    return lc.watch(lambda: nullcontext(SimpleNamespace()), "run-1", "v", stop)


LOST = psycopg.OperationalError("gone")


def test_the_watch_survives_a_lost_connection_also_at_the_end(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    w = _watch(monkeypatch, [[row("I", "a")], LOST, LOST, [row("I", "a", "b")]], stop_after=2)
    assert [len(v.alarm_ids) for v in w.versions["I"]] == [1, 2]


def test_the_watch_gives_up_when_the_last_read_keeps_failing(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    with pytest.raises(psycopg.OperationalError):
        _watch(monkeypatch, [LOST] * (lc.LAST_READS + 1), stop_after=1)


def test_a_pace_without_quiet_time_is_refused() -> None:
    args = SimpleNamespace(interval_seconds=60.0, day=DAY)
    with pytest.raises(detect_check.CheckError, match="no quiet time"):
        lc.run_check(args)  # type: ignore[arg-type]
