from __future__ import annotations

from datetime import date
from pathlib import Path
from typing import Any

import pytest

from evaluation import correlate_check as cc
from evaluation import detect_check

SITE = {"node_id": "SITE-1", "score": 3.0, "signature": "site_power"}
AGG = {"node_id": "AGG-1", "score": 2.0, "signature": None}
A = cc.Incident(("ALM-1", "ALM-2"), (SITE, AGG), ())


def test_identical_sides_match() -> None:
    assert cc.compare({"INC-a": A}, {"INC-a": A}) == []


def test_every_kind_of_difference_is_named() -> None:
    moved = cc.Incident(("ALM-1",), A.candidates, ())
    rescored = cc.Incident(A.alarm_ids, ({**SITE, "score": 3.0000000001}, AGG), ())
    flagged = cc.Incident(A.alarm_ids, A.candidates, ("evidence incomplete: 1 telemetry rows",))
    assert cc.compare(
        {"INC-a": A, "INC-b": A, "INC-c": A, "INC-s": A},
        {"INC-a": moved, "INC-b": rescored, "INC-c": flagged, "INC-o": A},
    ) == [
        "only streamed: INC-s",
        "only offline: INC-o",
        "INC-a: alarm_ids differ",
        "INC-b: candidates differ",  # exact: no tolerance on scores
        "INC-c: violations differ",
    ]


def test_render_states_the_verdict_and_the_counts() -> None:
    ok = cc.Report(date(2013, 12, 3), "run-1", 757, 6, 6, [])
    assert "2013-12-03 (validation, SYNTHETIC faults): MATCH" in cc.render(ok)
    assert "Incidents: streamed 6, offline 6." in cc.render(ok)
    bad = cc.Report(date(2013, 12, 3), "run-1", 757, 6, 5, ["only streamed: INC-s"])
    assert "MISMATCH" in cc.render(bad) and "- only streamed: INC-s" in cc.render(bad)


class FakeStore:
    """`PgStore.unwritten` answers in order (the correlator catching up)."""

    def __init__(self, answers: list[tuple[list[str], set[str]]]) -> None:
        self.answers = answers

    def unwritten(self, run: str, version: str) -> tuple[list[str], set[str]]:
        return self.answers.pop(0) if len(self.answers) > 1 else self.answers[0]


def test_the_wait_ends_when_every_alarm_is_in_an_incident(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(cc.time, "sleep", lambda _s: None)
    store = FakeStore([(["ALM-2"], {"ALM-1"}), ([], {"ALM-1", "ALM-2"})])
    assert cc.wait_for_correlator(store, "run-1", "v", 60) == 2  # type: ignore[arg-type]
    assert cc.wait_for_correlator(FakeStore([([], set())]), "run-1", "v", 60) == 0  # type: ignore[arg-type]


def test_the_wait_times_out_naming_the_open_alarms(monkeypatch: pytest.MonkeyPatch) -> None:
    clock = iter([0.0, 10.0, 100.0])
    monkeypatch.setattr(cc.time, "monotonic", lambda: next(clock))
    monkeypatch.setattr(cc.time, "sleep", lambda _s: None)
    with pytest.raises(detect_check.CheckError, match="1 alarms of run-1 are in no incident"):
        cc.wait_for_correlator(FakeStore([(["ALM-1"], set())]), "run-1", "v", 60)  # type: ignore[arg-type]


class FakeConn:
    def __init__(self, row: tuple[Any, ...] | None) -> None:
        self.row = row

    def execute(self, query: str, params: object = None) -> FakeConn:
        return self

    def fetchone(self) -> tuple[Any, ...] | None:
        return self.row

    def fetchall(self) -> list[tuple[Any, ...]]:
        return [] if self.row is None else [self.row]


def test_streamed_alarm_ids_are_sorted_whatever_order_the_database_gives() -> None:
    conn = FakeConn(("INC-a", ["ALM-2", "ALM-1"], [SITE, AGG], []))
    assert cc.streamed_incidents(conn, "run-1", "v") == {"INC-a": A}  # type: ignore[arg-type]


@pytest.mark.parametrize(
    ("row", "message"),
    [(None, "never run"), (("correlation/1-old",), "runs correlation/1-old")],
)
def test_a_missing_or_other_correlator_version_is_refused(
    row: tuple[str] | None, message: str
) -> None:
    with pytest.raises(detect_check.CheckError, match=message):
        cc.require_running(FakeConn(row), "correlation/1-new")  # type: ignore[arg-type]
    cc.require_running(FakeConn(("correlation/1-new",)), "correlation/1-new")  # type: ignore[arg-type]


def test_no_alarms_correlate_to_no_incidents() -> None:
    assert cc.offline_incidents(Path("no-data"), date(2013, 12, 3), [], None) == {}  # type: ignore[arg-type]
