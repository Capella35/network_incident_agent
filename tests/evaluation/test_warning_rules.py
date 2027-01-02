"""The fixed rules that warn about an incident, and when one is wrong (milestone 19)."""

from __future__ import annotations

from dataclasses import replace
from typing import Any

import pytest

from classification.label import Label
from correlation.rank import Candidate, Ranking
from evaluation import warning_rules as wr
from evaluation.metrics import Grade
from evaluation.warning_rules import Errors
from tests.evaluation.conftest import FAULTS

FAULT = FAULTS[1]  # a site's power


def _inc(*roots: dict[str, Any], category: str = FAULT.fault_type, **over: Any) -> dict[str, Any]:
    return {
        "root_candidates": list(roots) or [_root()],
        "fault_category": category,
        "constraint_violations": [],
        "label_violations": [],
    } | over


def _root(node: str = FAULT.root_node, signature: str | None = FAULT.fault_type) -> dict[str, Any]:
    return {"node_id": node, "signature": signature}


@pytest.mark.parametrize(
    ("inc", "rules"),
    [
        (_inc(), ""),
        (_inc(_root(signature=None)), "AC"),
        (_inc(_root(signature=None), _root("CELL-1-1")), "C"),  # a lower candidate matches
        (_inc(category="backhaul"), "C"),
        (_inc(constraint_violations=["x"]), "B"),
        (_inc(label_violations=["x"]), "B"),
    ],
)
def test_a_rule_fires_on_what_is_stored(inc: dict[str, Any], rules: str) -> None:
    assert "".join(n[0] for n, rule in wr.RULES.items() if rule(inc)) == rules


def test_wrong_is_the_root_or_the_label_or_both() -> None:
    right = Errors(root=False, label=False, false_incident=False)
    assert wr.errors(_inc(), Grade(FAULT)) == right and not right.wrong
    assert wr.errors(_inc(_root("SITE-2")), Grade(FAULT)) == replace(right, root=True)
    assert wr.errors(_inc(category="backhaul"), Grade(FAULT)) == replace(right, label=True)
    assert replace(right, root=True).wrong and replace(right, label=True).wrong


def test_a_false_incident_is_wrong_whatever_its_label_and_an_unclear_one_is_not_graded() -> None:
    false = wr.errors(_inc(category="no_fault"), Grade(None))
    assert false == Errors(root=True, label=False, false_incident=True) and false.wrong
    assert wr.errors(_inc(), Grade(None, unclear=True)) is None


def test_a_compound_cut_is_right_only_if_both_links_are_named() -> None:
    both = Grade(replace(FAULT, root_node="LNK-1", second_root="LNK-2"))
    one = wr.errors(_inc(_root("LNK-1")), both)
    pair = wr.errors(_inc(_root("LNK-2") | {"also": "LNK-1"}), both)
    assert one is not None and one.root
    assert pair is not None and not pair.root


def test_an_incident_in_memory_reads_as_its_stored_row() -> None:
    ranking = Ranking((Candidate("SITE-1", "Site", 1.0, None, (), 1.0, 1.0),), ("no signature",))
    label = Label(FAULT.fault_type, None, None, 0.4, (), "classifier/7")
    inc = wr.record(ranking, label)
    assert inc["fault_category"] == FAULT.fault_type and inc["root_candidates"][0]["matches"] == {}
    assert [n[0] for n in wr.marked(inc)] == ["A", "B", "C"]
