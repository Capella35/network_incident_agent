from __future__ import annotations

from dataclasses import replace
from datetime import date
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest

from classification.label import Label
from evaluation import correlate_check as cc
from evaluation import detect_check
from tests.fakes import FakeDbSettings

SITE = {"node_id": "SITE-1", "score": 3.0, "signature": "site_power"}
AGG = {"node_id": "AGG-1", "score": 2.0, "signature": None}
LABEL = Label("site_power", "major", "field_ops", 0.875, (), "classifier/4")
A = cc.Incident(("ALM-1", "ALM-2"), (SITE, AGG), (), "power gone at the site", LABEL)


def test_identical_sides_match() -> None:
    assert cc.compare({"INC-a": A}, {"INC-a": A}) == []


def test_every_kind_of_difference_is_named() -> None:
    moved = replace(A, alarm_ids=("ALM-1",))
    rescored = replace(A, candidates=({**SITE, "score": 3.0000000001}, AGG))
    flagged = replace(A, violations=("evidence incomplete: 1 telemetry rows",))
    unreported = replace(A, reported_description=None)
    surer = replace(A, label=replace(LABEL, confidence=0.8750000001))
    assert cc.compare(
        {"INC-a": A, "INC-b": A, "INC-c": A, "INC-d": A, "INC-e": A, "INC-s": A},
        {
            "INC-a": moved,
            "INC-b": rescored,
            "INC-c": flagged,
            "INC-d": unreported,
            "INC-e": surer,
            "INC-o": A,
        },
    ) == [
        "only streamed: INC-s",
        "only offline: INC-o",
        "INC-a: alarm_ids differ",
        "INC-b: candidates differ",  # exact: no tolerance on scores
        "INC-c: violations differ",
        "INC-d: reported_description differ",
        "INC-e: label differ",  # exact: no tolerance on the confidence either
    ]


def test_only_what_an_action_touched_is_left_out_of_the_comparison() -> None:
    offline = {"I": "abc", "K": "k", "M": "m"}  # incident -> its alarms
    streamed = {"I": "a", "J": "bc", "K": "k", "X": "m"}
    assert cc.untouched(streamed, offline, ["I"]) == cc.Untouched({"K", "X"}, {"K", "M"}, set())
    assert cc.untouched(streamed, offline, []) == cc.Untouched(set(streamed), set(offline), set())


def test_a_neighbor_that_took_in_later_alarms_is_named_not_compared() -> None:
    offline, streamed = {"I": "ab", "N": "n", "K": "k"}, {"I": "a", "N": "bn", "K": "k"}
    assert cc.untouched(streamed, offline, ["I"]) == cc.Untouched({"K"}, {"K"}, {"N"})


def test_render_states_the_verdict_and_the_counts() -> None:
    ok = cc.Report(date(2013, 12, 3), "run-1", 757, 6, 6, "classifier/4", [])
    assert "2013-12-03 (validation, SYNTHETIC faults): MATCH" in cc.render(ok)
    assert "Incidents: streamed 6, offline 6. Labeled by: classifier/4." in cc.render(ok)
    bad = cc.Report(date(2013, 12, 3), "run-1", 757, 6, 5, None, ["only streamed: INC-s"])
    assert "Labeled by: no classifier (unlabeled)." in cc.render(bad)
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
    row = ("INC-a", ["ALM-2", "ALM-1"], [SITE, AGG], [], A.reported_description)
    labels = ("site_power", "major", "field_ops", 0.875, [], "classifier/4")
    conn = FakeConn((*row, *labels))
    assert cc.streamed_incidents(conn, "run-1", "v") == {"INC-a": A}  # type: ignore[arg-type]
    unlabeled = FakeConn((*row, *(None,) * 4, [], None))
    got = cc.streamed_incidents(unlabeled, "run-1", "v")  # type: ignore[arg-type]
    assert got == {"INC-a": replace(A, label=None)}


def test_the_classifier_is_the_one_version_the_run_names() -> None:
    assert cc.classifier_of({"INC-a": A, "INC-b": A}) == "classifier/4"
    assert cc.classifier_of({"INC-a": replace(A, label=None)}) is None
    assert cc.classifier_of({}) is None
    with pytest.raises(detect_check.CheckError, match="labeled by"):
        cc.classifier_of({"INC-a": A, "INC-b": replace(A, label=None)})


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
    assert cc.offline_incidents(Path("no-data"), date(2013, 12, 3), [], None, None) == {}  # type: ignore[arg-type]


def test_final_eval_reaches_the_replay_and_the_offline_side(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    seen: dict[str, object] = {}

    def replay_day(*_a: object, final_eval: bool, **_k: object) -> str:
        seen["replay"] = final_eval
        return "correlate-check-2013-12-16-abc"

    def offline(*_a: object, final_eval: bool) -> dict[str, cc.Incident]:
        seen["offline"] = final_eval
        return {}

    monkeypatch.setattr(cc.DbSettings, "from_env", lambda _role: FakeDbSettings(FakeConn(None)))
    monkeypatch.setattr(cc, "require_running", lambda *_a: None)
    monkeypatch.setattr(cc.detect_check, "replay_day", replay_day)
    monkeypatch.setattr(cc, "wait_for_correlator", lambda *_a: 0)
    monkeypatch.setattr(cc.PgStore, "alarms", lambda _self, _run: [])
    monkeypatch.setattr(cc, "offline_incidents", offline)
    day = date(2013, 12, 16)
    spec: Any = SimpleNamespace(config=None)
    r = cc.run_check(Path(), Path(), day, spec, load=None, timeout_s=0, final_eval=True)  # type: ignore[arg-type]
    assert seen == {"replay": True, "offline": True}
    assert cc.render(r).startswith("# Correlator parity check: 2013-12-16 (test, SYNTHETIC")
