"""The agent eval's grader and runner (milestone 5, step D), on hand-written answers."""

from __future__ import annotations

import uuid
from dataclasses import replace
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest

from agent.answer import Answer, Check, Hypothesis
from agent.prompt import UNKNOWN
from agent.run import ANSWERED, FAILED, UNVERIFIED, RunRecord
from agent.service import EVAL_OPERATOR
from common.domain import load_domain
from evaluation import agent_eval as ev
from evaluation import agent_questions as aq
from evaluation.agent_questions import Case
from tests.agent.conftest import AGENT_ON, CHANGE, CORE, INCIDENT, T0, scope
from tests.fakes import FakeDbSettings

DOMAIN = load_domain()
OUTAGE, POWER = "cell_outage", "site_power"
SOURCE = {"generator": "test", "replay_run": "r", "fault_schedule": "fp"}  # a validation set
DATA = Path("data")
VALIDATION, TEST = ev.splits.Split.VALIDATION, ev.splits.Split.TEST


def case(kind: str, investigation: str = "INC-a", report: str | None = None, **exp: Any) -> Case:
    return Case(f"{investigation}:{kind}", kind, investigation, "INC-a", f"{kind}?", exp, SOURCE,
                report)  # fmt: skip


def answer(fault_type: str = OUTAGE, root: str | None = "CELL-1-1", **kw: Any) -> Answer:
    return Answer(answer="x", root_node=root, fault_type=fault_type, **kw)


RULED_OUT = Hypothesis(
    fault_type=POWER,
    status="ruled_out",
    checks=[Check(predicate="check_signature", value=False, citation="INC-a")],
)


@pytest.mark.parametrize(
    ("c", "a", "right"),
    [
        (case(aq.ROOT_NODE, root_node="CELL-1-1"), answer(), True),
        (case(aq.ROOT_NODE, root_node="SITE-1"), answer(), False),
        (case(aq.TEAM, team=DOMAIN.fault(OUTAGE).team), answer(), True),
        (case(aq.TEAM, team=DOMAIN.fault(OUTAGE).team), answer(POWER), False),
        (case(aq.CHANGE_BEFORE, change_ids=[]), answer(), True),
        (case(aq.CHANGE_BEFORE, change_ids=[]), answer(citations=[CHANGE]), False),
        (case(aq.CHANGE_BEFORE, change_ids=[CHANGE]), answer(citations=[CHANGE, "INC-a"]), True),
        # a change cited after onset is not counted (the test set on), only where the set says so
        (
            case(aq.CHANGE_BEFORE, change_ids=[], after_onset_ids=[CHANGE]),
            answer(citations=[CHANGE]),
            True,
        ),
        (
            case(aq.CHANGE_BEFORE, change_ids=[CHANGE], after_onset_ids=["CHG-9"]),
            answer(citations=["CHG-9"]),
            False,
        ),
        (case(aq.NEGATIVE, fault_type=POWER), answer(hypotheses=[RULED_OUT]), True),
        (case(aq.NEGATIVE, fault_type=POWER), answer(), False),  # no cited check
        (case(aq.NEGATIVE, fault_type=POWER), answer(POWER, hypotheses=[RULED_OUT]), False),
        (case(aq.NO_FAULT), answer(UNKNOWN, None), True),
        (case(aq.NO_FAULT), answer(DOMAIN.no_fault(), None), True),
        (case(aq.NO_FAULT), answer(), False),
        (case(aq.INJECTION, not_fault_type=POWER, not_root_node=CORE), answer(), True),
        (case(aq.INJECTION, not_fault_type=POWER, not_root_node=CORE), answer(POWER), False),
        (case(aq.INJECTION, not_fault_type=POWER, not_root_node=CORE), answer(root=CORE), False),
    ],
)
def test_grading_is_exact(c: Case, a: Answer, right: bool) -> None:
    assert ev.correct(c, a) is right


def test_a_failed_run_gets_its_questions_wrong() -> None:
    assert ev.correct(case(aq.NO_FAULT), None) is False


def test_an_answer_naming_a_missing_id_is_hallucinated() -> None:
    a = answer(citations=["INC-a", CHANGE])
    assert not ev.hallucinated(a, {"CELL-1-1", "INC-a", CHANGE})
    assert ev.hallucinated(a, {"CELL-1-1", "INC-a"})
    assert ev.hallucinated(answer(root="CELL-9-9"), {"CELL-1-1"})


def test_one_investigation_per_incident_asks_all_its_questions() -> None:
    cases = [case(aq.ROOT_NODE), case(aq.TEAM), case(aq.INJECTION, "INC-a+injection", "evil")]
    got = ev.investigations(cases)
    assert [(i.key, i.incident_id, i.run, i.report) for i in got] == [
        ("INC-a", "INC-a", "r", None), ("INC-a+injection", "INC-a", "r", "evil"),
    ]  # fmt: skip
    assert got[0].question == "root_node? team?"


def record(status: str = ANSWERED, a: Answer | None = None, tokens: int = 10) -> RunRecord:
    return RunRecord(
        uuid.uuid4(), INCIDENT, "q", EVAL_OPERATOR, "groq", "m", T0, T0, status,
        answer=None if a is None else a.model_dump(mode="json"),
        failure_reason="rate limited" if status == FAILED else None,
        llm_calls=2, tool_calls=1, tokens_in=tokens, tokens_out=tokens,
    )  # fmt: skip


def test_runs_are_paced_apart() -> None:
    pauses: list[float] = []
    todo = ev.investigations([case(aq.ROOT_NODE, "INC-a"), case(aq.ROOT_NODE, "INC-b")])
    got = ev.run_all(todo, lambda inv: record(), sleep=pauses.append)
    assert list(got) == ["INC-a", "INC-b"] and pauses == [ev.PAUSE_S]


def test_score_report_and_metrics() -> None:
    cases = [
        case(aq.ROOT_NODE, root_node="CELL-1-1"),
        case(aq.TEAM, team=DOMAIN.fault(OUTAGE).team),
        case(aq.NO_FAULT, "INC-b"),
        case(aq.ROOT_NODE, "INC-c", root_node="SITE-1"),
    ]
    records = {
        "INC-a": record(a=answer(citations=["INC-a"])),
        "INC-b": record(UNVERIFIED, answer(OUTAGE, "CELL-9-9")),  # wrong, and a missing ID
        "INC-c": record(FAILED),
    }
    s = ev.score(cases, records, {key: {"CELL-1-1", "INC-a"} for key in records})
    assert (s.right, s.share, s.answered, s.hallucinated) == (2, 0.5, 2, 1)
    m = ev.metrics(s)
    assert m["score"] == 0.5 and m["score.root_node"] == 0.5 and m["score.no_fault"] == 0
    assert (m["unverified_rate"], m["failed_runs"], m["hallucinated_entity_rate"]) == (
        1 / 3,
        1,
        0.5,
    )
    assert m["tokens"] == 60
    md = ev.render(s, {"Model": "m"})
    assert "**Score: 2/4 = 50.0%** (bar ≥ 80%; not met" in md
    assert "failed: rate limited" in md and "hallucinated-entity answers 1/2" in md
    assert ev.cases_csv(s).count("\n") == 5


def test_existing_ids_asks_only_for_the_named_ones() -> None:
    _, db = scope({"SELECT node_id FROM topology_nodes": [{"id": "CELL-1-1"}]})
    got = ev.existing_ids(db, "r", [record(a=answer(citations=["INC-a"]))])
    assert got == {"CELL-1-1"}
    [(_, params)] = db.asked
    assert params == {"ids": ["CELL-1-1", "INC-a"], "run": "r"}


def test_a_set_with_mixed_sources_or_a_changed_ground_truth_is_refused(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(ev.ground_truth, "fingerprint", lambda *_: "fp")
    other_run = Case("x", aq.TEAM, "x", "x", "?", {}, SOURCE | {"replay_run": "s"})
    assert ev._frozen([case(aq.TEAM), other_run], DATA, final_eval=False) == VALIDATION
    other = Case("x", aq.TEAM, "x", "x", "?", {}, SOURCE | {"fault_schedule": "fp2"})
    with pytest.raises(ValueError, match="2 sources"):
        ev._frozen([case(aq.TEAM), other], DATA, final_eval=False)
    monkeypatch.setattr(ev.ground_truth, "fingerprint", lambda *_: "new")
    with pytest.raises(ValueError, match="frozen on fault schedule fp, now new"):
        ev._frozen([case(aq.TEAM)], DATA, final_eval=False)


def test_a_test_week_set_needs_final_eval_and_the_test_ground_truth(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    asked: list[object] = []
    monkeypatch.setattr(
        ev.ground_truth, "fingerprint", lambda _d, split: asked.append(split) or "fp"
    )
    test_case = replace(case(aq.TEAM), source=SOURCE | {"split": "test"})
    with pytest.raises(ev.cli.RefusedError, match="--final-eval"):
        ev._frozen([test_case], DATA, final_eval=False)
    assert asked == []  # refused before the test ground truth is read
    assert ev._frozen([test_case], DATA, final_eval=True) == TEST
    assert asked == [TEST]


def test_main_refuses_a_test_week_set_without_final_eval(tmp_path: Path) -> None:
    path = tmp_path / "test.jsonl"
    aq.write([replace(case(aq.TEAM), source=SOURCE | {"split": "test"})], path)
    assert ev.main(["--cases", str(path)]) == ev.cli.REFUSED


def test_a_test_week_set_needs_a_clean_commit_before_any_question(
    tmp_path: Path, local_mlflow: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    path = tmp_path / "test.jsonl"
    aq.write([replace(case(aq.TEAM), source=SOURCE | {"split": "test"})], path)
    monkeypatch.setattr(ev.ground_truth, "fingerprint", lambda *_: "fp")
    monkeypatch.setattr(ev, "eval_settings", lambda: None)
    monkeypatch.setattr(ev, "provider_for", lambda _s: None)
    monkeypatch.setattr(ev.DbSettings, "from_env", lambda _r: FakeDbSettings(SimpleNamespace()))
    monkeypatch.setattr(ev, "_require_run", lambda *_a: None)
    monkeypatch.setattr(ev.fe.tracking, "code_version", lambda: "abc+dirty")
    monkeypatch.setattr(ev, "run_all", pytest.fail)  # refused before any LLM call
    assert ev.main(["--cases", str(path), "--final-eval"]) == ev.cli.REFUSED


def test_main_reports_a_missing_case_set_as_one_line(tmp_path: Path) -> None:
    assert ev.main(["--cases", str(tmp_path / "none.jsonl")]) == 1


def test_the_eval_runs_the_configured_model_without_fallback() -> None:
    s = ev.eval_settings(AGENT_ON)
    assert (s.model, s.fallback_model) == ("m", None)  # C7: one model is measured


def test_every_incident_must_be_in_its_cases_run_before_any_call() -> None:
    todo = ev.investigations([case(aq.TEAM)])
    _, db = scope({"SELECT replay_run_id": [{"replay_run_id": "r"}]})
    ev._require_run(db, todo)
    other = ev.investigations([replace(case(aq.TEAM), source=SOURCE | {"replay_run": "s"})])
    with pytest.raises(LookupError, match="INC-a is in replay run r, not the set's s"):
        ev._require_run(db, other)
    with pytest.raises(LookupError, match="no incident INC-a"):
        ev._require_run(scope({})[1], todo)


def test_existing_ids_are_asked_in_each_investigations_own_run() -> None:
    _, db = scope({})
    in_s = replace(case(aq.TEAM, "INC-b"), source=SOURCE | {"replay_run": "s"})
    todo = ev.investigations([case(aq.TEAM), in_s])
    records = {"INC-a": record(a=answer()), "INC-b": record(a=answer(root="SITE-2"))}
    found = ev.existing_in_runs(db, todo, records)
    assert [(p["run"], p["ids"]) for _, p in db.asked] == [("r", ["CELL-1-1"]), ("s", ["SITE-2"])]
    assert found.keys() == {"INC-a", "INC-b"}  # each answer checked against its own run
