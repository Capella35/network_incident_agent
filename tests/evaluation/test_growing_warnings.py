"""Rule C against today's warnings while an incident grows (milestone 20)."""

from __future__ import annotations

from dataclasses import replace
from pathlib import Path

import pytest

from classification.label import Label, Labeled
from evaluation import growing_warnings as gw
from evaluation import live_speed as ls
from evaluation.warning_report import Incident, Rate
from evaluation.warning_rules import DISAGREEMENT, TODAY, Errors
from tests.correlation.conftest import t
from tests.evaluation.test_live_speed import ALARMS, END, _make, _store

OK = Errors(root=False, label=False, false_incident=False)
BAD = replace(OK, root=True)


def _inc(errors: Errors, *rules: str) -> Incident:
    return Incident(errors, "backhaul", 0.9, rules)


# 20 incidents, 4 wrong. Today's warnings mark 3 of them and 5 right ones, C the same 3 and 1.
SCHEDULE = [
    *[_inc(BAD, TODAY, DISAGREEMENT)] * 3,
    _inc(BAD),
    _inc(OK, TODAY, DISAGREEMENT),
    *[_inc(OK, TODAY)] * 4,
    *[_inc(OK)] * 11,
]


def _label(w: Labeled, category: str = "cell_outage") -> Labeled:
    return replace(w, label=Label(category, None, None, 0.9, (), "classifier/7"))


def test_the_screen_keeps_the_version_shown_after_each_wait() -> None:
    screen = gw.Screen()
    lived = ls.live(ALARMS, _store(), _make, start=t(0), end=END, watcher=screen)
    sizes = {
        wait: [len(w.correlated.incident.alarm_ids) for w in seen.values()]
        for wait, seen in screen.seen.items()
    }
    assert sizes == {0: [1], 30: [4], 60: [4], 120: [4]}  # one alarm every 10 minutes, four
    assert len(lived.final) == 1


def test_a_wait_the_days_do_not_reach_keeps_the_final_version() -> None:
    screen = gw.Screen()
    lived = ls.live(ALARMS, _store(), _make, start=t(0), end=t(4), watcher=screen)
    assert screen.seen[120] == {}
    screen.seen = {w: {} for w in gw.WAITS}
    got = gw.grown(screen, {i: _label(w) for i, w in ls.by_id(lived.final).items()}, ())
    assert len(got.stages["120 min"]) == 1


def test_a_mark_that_changes_as_the_incident_grows_is_counted() -> None:
    lived = ls.live(ALARMS, _store(), _make, start=t(0), end=END, watcher=(screen := gw.Screen()))
    (i, last), *_ = ls.by_id(lived.final).items()
    signature = last.correlated.ranking.root.signature or "cell_outage"
    agrees, differs = _label(last, signature), _label(last, "backhaul")
    screen.seen = {w: {i: differs} for w in gw.WAITS}
    got = gw.grown(screen, {i: agrees}, ())
    unsigned = last.correlated.ranking.root.signature is None
    assert (got.kept, got.appeared, got.disappeared) == (1, 0, 0 if unsigned else 1)
    assert [len(s) for s in got.stages.values()] == [1] * 5
    with pytest.raises(ValueError, match="no label"):
        gw.grown(screen, {i: last}, ())


def test_c_is_compared_with_today_s_warnings_on_the_same_schedules() -> None:
    v = gw.versus([SCHEDULE] * 3)
    assert (v.today.marked.value, v.mark.marked.value) == (0.4, 0.2)
    assert v.marked.value == pytest.approx(-0.2) and v.caught.value == 0
    assert v.marked.low == v.marked.high  # equal schedules: no spread
    assert v.passes and v.mark.right.value == 0.75


@pytest.mark.parametrize(
    "worse",
    [
        {"marked": Rate(-0.01, -0.02, 0.0)},  # not surely fewer
        {"caught": Rate(-0.01, -0.03, 0.01)},  # maybe over 2 points missed
    ],
)
def test_a_limit_is_held_at_the_cautious_end(worse: dict[str, Rate]) -> None:
    v = gw.versus([SCHEDULE] * 3)
    assert not replace(v, **worse).passes
    right = replace(v.mark, right=Rate(0.53, 0.49, 0.57))
    assert not replace(v, mark=right).passes


def test_the_run_reports_the_judged_time_and_every_other(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    stages = {n: SCHEDULE for n in ("0 min", "30 min", "60 min", "120 min", gw.FINAL)}
    found = [gw.Grown(stages, kept=20, appeared=2, disappeared=1)] * 2
    monkeypatch.setattr(gw.wr, "current_arm", lambda: None)
    monkeypatch.setattr(gw.wr, "over_schedules", lambda *_a: (found, 1.0))
    monkeypatch.setattr(gw.wr, "provenance", lambda *_a: {"Code": "abc"})
    published: list[str] = []
    monkeypatch.setattr(gw.wr, "publish", lambda _d, role, *_a: published.append(role))
    md = gw.wr.judge(gw.MEASUREMENT, Path("data"), schedules=2, workers=1)
    assert "**No verdict" in md and "**Passes.**" not in md and "appears on 4/40 (10.0%)" in md
    assert published == [f"{gw.ROLE}-partial"]
    assert "**Passes.**" in gw.render(found, {}, whole=True)
    assert all(f"| {n} | 8/40 (20.0%) | {DISAGREEMENT} |" in md for n in stages)
    assert gw.main([]) == 1  # all the schedules: the baseline must be reproduced first
