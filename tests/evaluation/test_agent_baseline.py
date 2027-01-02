"""The pipeline read out as an answer, and its comparison with the recorded agent's."""

from __future__ import annotations

from dataclasses import replace
from pathlib import Path
from types import SimpleNamespace

import pytest

from agent.answer import Answer
from agent.prompt import UNKNOWN
from evaluation import agent_baseline as ab
from evaluation import agent_eval as ev
from evaluation import agent_questions as aq
from evaluation.agent_questions import Stored
from tests.agent.conftest import CELL, CELL_FAULT, CHANGE, CHANGE_FAULT, SITE, T0, incident_row
from tests.evaluation.test_agent_eval import SOURCE, answer, case, record
from tests.fakes import FakeDbSettings

INC = Stored(
    "r", "INC-a", T0, T0, (CELL,), ((CELL, T0),), None,
    {CELL_FAULT: True, CHANGE_FAULT: False}, (CHANGE,), ("CHG-9",),
)  # fmt: skip


def test_the_pipeline_s_own_answer_is_read_out() -> None:
    a = ab.read_out(INC, incident_row(fault_category=CELL_FAULT))
    assert (a.root_node, a.fault_type) == (SITE, CELL_FAULT)
    assert a.cited() == ["INC-a", CHANGE]  # not the change after onset
    assert ev.correct(case(aq.NEGATIVE, fault_type=CHANGE_FAULT), a)
    assert not ev.correct(case(aq.NEGATIVE, fault_type=CELL_FAULT), a)


def test_an_incident_without_a_label_or_a_candidate_is_answered_unknown() -> None:
    a = ab.read_out(INC, incident_row(root_candidates=[]))
    assert (a.root_node, a.fault_type) == (None, UNKNOWN)


def _recorded() -> tuple[list[aq.Case], dict[str, Answer | None]]:
    """Two questions on one incident the agent got right, and one run that failed."""
    cases = [
        case(aq.ROOT_NODE, root_node="CELL-1-1"),
        case(aq.CHANGE_BEFORE, change_ids=[]),
        case(aq.NO_FAULT, "INC-a+2"),
    ]
    records = {"INC-a": record(a=answer()), "INC-a+2": record("failed")}
    s = ev.score(cases, records, {k: set() for k in records})
    return cases, ab.recorded(ev.cases_csv(s))


def test_the_recorded_answers_are_read_back_and_compared_question_by_question() -> None:
    cases, agent = _recorded()
    assert list(agent.values()) == [answer(), answer(), None]
    found = ab.pairs(cases, {"INC-a": answer(UNKNOWN, "SITE-1")}, agent)
    assert [p.right for p in found] == [(False, True), (True, True), (True, False)]
    m = ab.metrics(found)
    assert (m["all.baseline"], m["all.agent"]) == (2, 2)
    assert (m["judged.questions"], m["judged.baseline_only"], m["judged.agent_only"]) == (2, 1, 1)
    md = ab.render(found, {"Code": "abc"})
    assert "| judged | 2 | 1 | 1 | 1 | 1 |" in md and "| failed | False |" in md


def test_an_agent_run_on_other_questions_is_an_error() -> None:
    cases, agent = _recorded()
    with pytest.raises(ValueError, match="not this case set's"):
        ab.pairs(cases[:1], {"INC-a": answer()}, agent)


def test_a_test_week_set_is_refused(tmp_path: Path) -> None:
    path = tmp_path / "test.jsonl"
    aq.write([replace(case(aq.TEAM), source=SOURCE | {"split": "test"})], path)
    assert ab.main(["--cases", str(path), "--agent-run", "x"]) == ab.cli.REFUSED


def test_a_set_is_compared_with_the_run_that_answered_it(
    tmp_path: Path, local_mlflow: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    cases, _ = _recorded()
    path = tmp_path / "validation.jsonl"
    aq.write(cases, path)
    records = {"INC-a": record(a=answer()), "INC-a+2": record("failed")}
    scored = ev.score(cases, records, {k: set() for k in records})
    digest = ab.hashlib.sha256(path.read_bytes()).hexdigest()[:8]
    runs = []
    for case_set in (digest, "other"):
        with ab.tracking.start_run("t", run_name="agent") as run:
            ab.mlflow.set_tags({"case_set": case_set, "model": "m", "code_version": "c"})
            ab.mlflow.log_text(ev.cases_csv(scored), "cases.csv")
        runs.append(run.info.run_id)
    monkeypatch.setattr(ab.DbSettings, "from_env", lambda _r: FakeDbSettings(SimpleNamespace()))
    monkeypatch.setattr(ev, "require_run", lambda *_a: None)
    monkeypatch.setattr(ab, "answers", lambda *_a: {"INC-a": answer()})
    assert "| root_node | 1 | 1 | 1 | 0 | 0 |" in ab.evaluate(path, runs[0])
    assert ab.main(["--cases", str(path), "--agent-run", runs[1]]) == 1


def test_each_incident_is_answered_from_its_own_replay_run(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(aq, "stored_of", lambda _c, run, _split, _span: [replace(INC, run=run)])
    asked: list[str] = []

    def stored_record(scope: ab.tools.Scope, _incident: str) -> dict[str, object]:
        asked.append(scope.run)
        return incident_row()

    monkeypatch.setattr(ab.tools, "incident_record", stored_record)
    got = ab.answers(None, ev.investigations([case(aq.TEAM), case(aq.INJECTION, "INC-a+i")]))
    assert list(got) == ["INC-a"] and asked == ["r"]
