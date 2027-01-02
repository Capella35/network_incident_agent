"""The warning rules' rates, limits and choice (milestone 19, step 2)."""

from __future__ import annotations

from dataclasses import replace
from pathlib import Path
from types import SimpleNamespace

import pytest

from evaluation import warning_report as wp
from evaluation.warning_rules import RULES, Errors

A, B, C = RULES
OK = Errors(root=False, label=False, false_incident=False)
BAD = replace(OK, root=True)


def _inc(errors: Errors = OK, confidence: float = 0.9, *rules: str) -> wp.Incident:
    return wp.Incident(errors, "backhaul", confidence, rules)


# 10 incidents, 2 wrong: A marks one wrong and one right, C both wrong ones and nothing else.
SCHEDULE = [_inc(BAD, 0.3, A, C), _inc(BAD, 0.8, C), _inc(OK, 0.4, A), *[_inc()] * 7]


def test_a_rule_s_rates_and_its_lift() -> None:
    r = wp.result([SCHEDULE] * 3, lambda i: A in i.rules)
    assert (r.marked.value, r.right.value, r.caught.value) == (0.2, 0.5, 0.5)
    assert r.unmarked_wrong.value == pytest.approx(1 / 8)
    assert r.lift.value == pytest.approx(2.5) and r.ratio.value == pytest.approx(4)
    assert r.marked.low == r.marked.high == 0.2  # equal schedules: no spread
    assert r.passes  # on every limit exactly


def test_a_limit_is_held_at_the_interval_s_cautious_end() -> None:
    nothing = [_inc()] * 10
    r = wp.result([SCHEDULE, SCHEDULE, SCHEDULE[:1] + nothing], lambda i: A in i.rules)
    assert r.right.value > wp.MIN_RIGHT and r.right.low == 0.5
    spread = [[_inc(BAD, 0.9, A)], [_inc(OK, 0.9, A), *nothing], [_inc(BAD, 0.9, A), *nothing]]
    r = wp.result(spread, lambda i: A in i.rules)
    assert r.right.value > wp.MIN_RIGHT > r.right.low and not r.passes


def test_low_confidence_marks_as_many_as_no_signature() -> None:
    cut = wp.confidence_cut(SCHEDULE)
    assert cut == 0.4
    assert sum(map(wp.rules(cut)[wp.LOW_CONFIDENCE], SCHEDULE)) == 2
    with pytest.raises(ValueError, match="marks nothing"):
        wp.confidence_cut([_inc()])


def test_the_rule_that_catches_most_goes_on_and_the_earlier_one_if_close() -> None:
    base = wp.result([SCHEDULE] * 2, lambda i: A in i.rules)

    def caught(value: float) -> wp.RuleResult:
        return replace(base, caught=wp.Rate(value, value, value))

    assert wp.chosen({A: caught(0.6), C: caught(0.7)}) == C
    assert wp.chosen({A: caught(0.695), C: caught(0.7)}) == A
    assert wp.chosen({A: caught(0.4), C: caught(0.3)}) is None


def test_a_run_reports_every_rule_only_if_it_reproduces_the_baseline(
    monkeypatch: pytest.MonkeyPatch, local_mlflow: None, capsys: pytest.CaptureFixture[str]
) -> None:
    champion = SimpleNamespace(version="7")
    monkeypatch.setattr(wp.classification_report, "classifier_champion", lambda _c: champion)
    monkeypatch.setattr(wp.ms, "over_seeds", lambda *_a: ([SCHEDULE] * 3, 1.0))
    monkeypatch.setattr(wp.data_prep, "require_processed_days", lambda *_a: {})
    monkeypatch.setattr(wp.data_prep, "snapshot", lambda *_a: "snap")
    assert wp.main([]) == 1 and not capsys.readouterr().out
    monkeypatch.setattr(wp, "BASELINE", (6, 30))
    champion.version = "8"  # refused before any schedule is scored
    with pytest.raises(ValueError, match="the limits stand beside"):
        wp.run(Path("data"))
    champion.version = "7"
    md = wp.run(Path("data"))
    assert "6/30 (20.0%) incidents wrong" in md
    assert all(f"| {name} |" in md for name in (*RULES, wp.LOW_CONFIDENCE))
    assert f"confirmation:** {C}." in md
