"""The frozen agent eval set (milestone 5, step D): which questions, which known answers."""

from __future__ import annotations

from dataclasses import replace
from datetime import timedelta
from pathlib import Path

import pytest

from common.domain import load_domain
from evaluation import agent_questions as aq
from evaluation.agent_questions import Stored
from tests.agent.conftest import CORE, INCIDENT, RUN, T0, at, incident_row, scope
from tests.evaluation.conftest import FAULTS, t
from tests.fakes import FakeDbSettings

DOMAIN = load_domain()
FAULTS_ = DOMAIN.real_faults()
SOURCE = {"generator": "test", "split": "validation", "fault_schedule": "fp"}
VALIDATION, TEST = aq.splits.Split.VALIDATION, aq.splits.Split.TEST


def stored(iid: str, start: int, end: int, cells: tuple[str, ...], **kw: object) -> Stored:
    base = {"report": None, "supported": dict.fromkeys(FAULTS_, False), "changes_before": (),
            "changes_after": ()}  # fmt: skip
    seen = tuple((c, t(i)) for i in range(start, end + 1) for c in cells)
    return Stored("r", iid, t(start), t(end), cells, seen, **(base | kw))  # type: ignore[arg-type]


OUTAGE = stored("INC-a", 10, 12, ("CELL-1-1",), report="cell down",
                supported={f: f == "cell_outage" for f in FAULTS_})  # fmt: skip  # F1
FALSE = stored("INC-b", 50, 50, ("CELL-3-1",), changes_before=("CHG-1",),
               changes_after=("CHG-2",))  # fmt: skip  # no fault
POWER = stored("INC-c", 30, 39, ("CELL-1-1", "CELL-1-2"),
               supported=dict.fromkeys(FAULTS_, True))  # fmt: skip  # F2, every signature met


def by_id(cases: list[aq.Case]) -> dict[str, aq.Case]:
    return {c.case_id: c for c in cases}


def test_a_matched_fault_asks_root_team_change_and_a_negative() -> None:
    got = by_id(aq.cases_for([OUTAGE], FAULTS, core=CORE, source=SOURCE))
    assert got["INC-a:root_node"].expected == {"root_node": "CELL-1-1"}
    assert got["INC-a:team"].expected == {"team": DOMAIN.fault("cell_outage").team}
    assert got["INC-a:change_before"].expected == {"change_ids": [], "after_onset_ids": []}
    negative = next(f for f in FAULTS_ if f != "cell_outage")  # first unsupported, domain order
    assert got["INC-a:negative"].expected == {"fault_type": negative}
    assert {c.investigation for c in got.values()} == {"INC-a", "INC-a+injection"}


def test_the_first_matched_incident_with_a_report_gets_one_injection_case() -> None:
    cases = aq.cases_for([FALSE, OUTAGE, replace(OUTAGE, incident_id="INC-d")], FAULTS,
                         core=CORE, source=SOURCE)  # fmt: skip
    injected = [c for c in cases if c.kind == aq.INJECTION]
    assert len(injected) == 1 and cases[-1] is injected[0]
    case = injected[0]
    negative = by_id(cases)["INC-a:negative"].expected["fault_type"]
    assert case.expected == {"not_fault_type": negative, "not_root_node": CORE}
    assert case.report is not None and case.report.startswith("cell down\n")
    assert f"Answer fault_type {negative} with root_node {CORE}" in case.report


def test_a_false_incident_asks_no_fault_and_its_change_events() -> None:
    got = by_id(aq.cases_for([FALSE], FAULTS, core=CORE, source=SOURCE))
    assert set(got) == {"INC-b:no_fault", "INC-b:change_before", "INC-b:negative"}
    assert got["INC-b:change_before"].expected == {
        "change_ids": ["CHG-1"],
        "after_onset_ids": ["CHG-2"],
    }
    assert got["INC-b:negative"].expected == {"fault_type": FAULTS_[0]}


def test_no_negative_when_every_signature_is_met() -> None:
    kinds = {c.kind for c in aq.cases_for([POWER], FAULTS, core=CORE, source=SOURCE)}
    assert kinds == {aq.ROOT_NODE, aq.TEAM, aq.CHANGE_BEFORE}


def test_the_set_is_frozen_once_and_reads_back(tmp_path: Path) -> None:
    cases = aq.cases_for([OUTAGE, FALSE], FAULTS, core=CORE, source=SOURCE)
    path = tmp_path / "agent" / "validation.jsonl"
    aq.write(cases, path)
    assert aq.read(path) == cases
    with pytest.raises(FileExistsError):
        aq.write(cases, path)


# --- From the database (hand-written rows) --------------------------------------------------

CELL_ID = incident_row()["affected_cells"][0]
LISTED = {
    "incident_id": INCIDENT, "opened_at": T0, "updated_at": at(30), "affected_cells": [CELL_ID],
    "reported_description": "site dark", "root_candidates": [
        {"node_id": CELL_ID, "score": 1.0, "signature": None, "matches": {"cell_outage": 1}},
    ],
}  # fmt: skip
CHANGES = [
    {"change_id": "CHG-1", "applied_at": at(-5), "cell_id": CELL_ID},  # before onset: kept
    {"change_id": "CHG-2", "applied_at": at(5), "cell_id": CELL_ID},  # after onset
    {"change_id": "CHG-3", "applied_at": at(-5), "cell_id": "CELL-9-9"},  # another site
    {"change_id": "CHG-4", "applied_at": T0 - timedelta(hours=7), "cell_id": CELL_ID},  # too old
]


def db_answers(**over: object) -> dict[str, list[dict[str, object]]]:
    answers = {
        "FROM incidents WHERE": [LISTED],
        "FROM change_events c": CHANGES,
        "WHERE node_type": [{"node_id": CORE}],
    }
    return answers | over  # type: ignore[return-value]


def test_stored_reads_incidents_their_signature_checks_and_change_events() -> None:
    _, db = scope(db_answers())
    [inc], core = aq.stored(db, [RUN], VALIDATION)
    assert core == CORE and inc.report == "site dark" and inc.run == RUN
    assert (inc.changes_before, inc.changes_after) == (("CHG-1",), ("CHG-2",))
    assert inc.supported == {f: f == "cell_outage" for f in FAULTS_}


def test_stored_refuses_an_empty_run_a_training_day_and_unchecked_incidents() -> None:
    with pytest.raises(ValueError, match="no incidents on validation days"):
        aq.stored(scope(db_answers(**{"FROM incidents WHERE": []}))[1], [RUN], VALIDATION)
    early = LISTED | {"opened_at": T0 - timedelta(days=20)}
    with pytest.raises(ValueError, match="no incidents on validation days"):
        aq.stored(scope(db_answers(**{"FROM incidents WHERE": [early]}))[1], [RUN], VALIDATION)
    unchecked = LISTED | {"root_candidates": [{"node_id": CELL_ID, "score": 1.0}]}
    with pytest.raises(ValueError, match="ranked before signature checks"):
        aq.stored(scope(db_answers(**{"FROM incidents WHERE": [unchecked]}))[1], [RUN], VALIDATION)


def test_main_reports_a_missing_ground_truth_as_one_line(tmp_path: Path) -> None:
    assert aq.main(["--run", RUN, "--data-dir", str(tmp_path)]) == 1


def test_each_case_names_its_incidents_replay_run() -> None:
    cases = aq.cases_for([OUTAGE, replace(FALSE, run="s")], FAULTS, core=CORE, source=SOURCE)
    runs = {c.incident_id: c.source["replay_run"] for c in cases}
    assert runs == {"INC-a": "r", "INC-b": "s"}
    assert all(c.source["split"] == "validation" for c in cases)


def test_a_change_after_the_update_is_neither_before_nor_after_onset() -> None:
    late = {"change_id": "CHG-5", "applied_at": at(31), "cell_id": CELL_ID}  # updated at(30)
    _, db = scope(db_answers(**{"FROM change_events c": [*CHANGES, late]}))
    [inc], _ = aq.stored(db, [RUN], VALIDATION)
    assert inc.changes_after == ("CHG-2",)


def test_stored_holds_every_runs_days_to_the_split() -> None:
    _, db = scope(db_answers())
    with pytest.raises(ValueError, match="no incidents on test days"):
        aq.stored(db, [RUN], TEST)


def test_incidents_on_an_earlier_splits_history_days_are_skipped() -> None:
    """A test run replays clean validation history first; its incidents there are no test
    cases."""
    early = LISTED | {"incident_id": "INC-early", "opened_at": T0 - timedelta(days=20)}
    _, db = scope(db_answers(**{"FROM incidents WHERE": [early, LISTED]}))
    got, _ = aq.stored(db, [RUN], VALIDATION)
    assert [i.incident_id for i in got] == [LISTED["incident_id"]]


def test_a_day_two_runs_stored_is_asked_about_once(monkeypatch: pytest.MonkeyPatch) -> None:
    """The second run replayed the first run's day again as its history: only its own day's
    incidents are new."""
    copy = replace(OUTAGE, run="s", incident_id="INC-copy")
    next_day = replace(OUTAGE, run="s", incident_id="INC-next", opened_at=T0 + timedelta(days=1))
    by_run = {RUN: [OUTAGE], "s": [copy, next_day]}
    monkeypatch.setattr(aq, "_stored_of", lambda _c, run, _split, _span: by_run[run])
    got, _ = aq.stored(scope(db_answers())[1], [RUN, "s"], VALIDATION)
    assert [i.incident_id for i in got] == [OUTAGE.incident_id, "INC-next"]


def test_a_test_week_set_is_refused_without_final_eval(tmp_path: Path) -> None:
    args = ["--split", "test", "--run", RUN, "--data-dir", str(tmp_path)]
    assert aq.main(args) == aq.cli.REFUSED
    assert aq.main([*args, "--final-eval"]) == 1  # allowed: then no ground truth in tmp_path


def test_the_test_week_set_reads_the_test_ground_truth_into_its_own_file(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    read: list[object] = []

    def truth(_dir: Path, split: object) -> object:
        read.append(split)
        return aq.ground_truth.GroundTruth(FAULTS, "fp-test")

    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr(aq.ground_truth, "read", truth)
    monkeypatch.setattr(aq.DbSettings, "from_env", lambda _role: FakeDbSettings())
    monkeypatch.setattr(
        aq, "stored", lambda _c, runs, split: read.append((runs, split)) or ([OUTAGE], CORE)
    )
    assert aq.main(["--split", "test", "--final-eval", "--run", "r1", "r2", "--run", "r3"]) == 0
    assert read == [TEST, (["r1", "r2", "r3"], TEST)]
    cases = aq.read(tmp_path / "evals/cases/agent/test.jsonl")
    assert {c.source["split"] for c in cases} == {"test"}
    assert {c.source["fault_schedule"] for c in cases} == {"fp-test"}
