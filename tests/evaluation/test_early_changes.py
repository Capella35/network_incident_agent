"""How often an incident changes after it is first shown (milestone 21)."""

from __future__ import annotations

from dataclasses import replace
from datetime import timedelta
from pathlib import Path

import pytest

from evaluation import early_changes as ec
from evaluation import growing_warnings as gw
from evaluation import live_speed as ls
from evaluation.warning_report import Incident
from evaluation.warning_rules import Errors
from tests.correlation.conftest import t
from tests.evaluation.test_growing_warnings import _label
from tests.evaluation.test_live_speed import ALARMS, END, _make, _store

GOOD = Incident(Errors(root=False, label=False, false_incident=False), "backhaul", 0.9, ())
BAD = replace(GOOD, errors=Errors(root=True, label=False, false_incident=False))
FALSE = replace(GOOD, errors=Errors(root=True, label=True, false_incident=True))

RIGHT = ec.Version(frozenset({"SITE-1"}), "backhaul", 4, GOOD)
OTHER_ROOT = replace(RIGHT, root=frozenset({"SITE-2"}), graded=BAD)
MINUTES = timedelta(minutes=1)


def _seen(early: list[ec.Version], final: list[ec.Version | None], lag: int = 0) -> ec.Seen:
    """Incidents as `early` until 20 minutes and as `final` (None: withdrawn) from 30."""
    first = {str(n): v for n, v in enumerate(early)}
    last = {str(n): v for n, v in enumerate(final) if v is not None}
    at = {w: first if w < ec.EARLY else last for w in ec.WAITS}
    return ec.Seen(at, last, [lag * MINUTES] * len(early))


# 20 incidents: 3 get another root (wrong to right), 1 is withdrawn.
SCHEDULE = _seen([OTHER_ROOT] * 3 + [RIGHT] * 17, [RIGHT] * 19 + [None])


@pytest.mark.parametrize(
    ("then", "final", "kind"),
    [
        (RIGHT, RIGHT, None),
        (replace(RIGHT, alarms=1), RIGHT, None),  # more alarms alone are no change
        (OTHER_ROOT, RIGHT, ec.ROOT),
        (replace(RIGHT, category="cell_outage"), RIGHT, ec.CATEGORY),
        (replace(OTHER_ROOT, category="cell_outage"), RIGHT, ec.BOTH),
        (RIGHT, None, ec.WITHDRAWN),
    ],
)
def test_what_counts_as_a_change(
    then: ec.Version, final: ec.Version | None, kind: str | None
) -> None:
    assert ec.change(then, final) == kind


def test_changes_are_counted_over_what_is_on_screen() -> None:
    assert ec.changed([SCHEDULE] * 2, 0).value == 0.2
    assert ec.changed([SCHEDULE] * 2, ec.EARLY).value == 0


def test_the_drop_in_wrong_ones_is_over_the_same_incidents() -> None:
    """A wrong incident that is withdrawn makes nothing better for the operator who waits."""
    gone = _seen([OTHER_ROOT, RIGHT], [None, RIGHT])
    assert ec.better([gone] * 2, ec.EARLY).value == 0
    assert ec.better([SCHEDULE] * 2, ec.EARLY).value == pytest.approx(-3 / 19)
    unclear = _seen([replace(OTHER_ROOT, graded=None), RIGHT], [RIGHT, RIGHT])
    assert len(ec.same(unclear, unclear.final)) == 1


def test_every_limit_can_fail() -> None:
    assert [b.met for b in ec.bars([SCHEDULE] * 3)] == [True, True, True]
    still = _seen([RIGHT] * 20, [RIGHT] * 20)
    assert [b.met for b in ec.bars([still] * 3)] == [False, False, True]
    late = replace(SCHEDULE, at={w: SCHEDULE.at[0] for w in ec.WAITS})
    assert [b.met for b in ec.bars([late] * 3)] == [True, False, False]


def test_a_limit_is_held_at_the_cautious_end() -> None:
    """Pooled 15% change, but the schedules differ: the interval reaches under 10%."""
    still = _seen([RIGHT] * 20, [RIGHT] * 20)
    mixed = [SCHEDULE, SCHEDULE, SCHEDULE, still]
    assert ec.changed(mixed, 0).value == pytest.approx(0.15)
    assert not ec.bars(mixed)[0].met


def test_the_live_run_is_read_as_versions() -> None:
    screen = gw.Screen(seen={w: {} for w in ec.WAITS})
    lived = ls.live(ALARMS, _store(), _make, start=t(0), end=END, watcher=screen)
    final = {i: _label(w) for i, w in ls.by_id(lived.final).items()}
    screen.seen = {
        wait: {i: _label(w, "backhaul" if wait < 30 else "cell_outage") for i, w in s.items()}
        for wait, s in screen.seen.items()
    }
    got = ec.seen(screen, final, ())
    (i,) = final
    assert [v[i].alarms for v in got.at.values()] == [1, 2, 3, 4, 4, 4]
    assert ec.changes(got, 20)[None] == 0 and ec.changes(got, 30) == {None: 1}
    assert got.lag == [timedelta(0)]
    assert got.final[i].graded is not None and got.final[i].graded.errors.false_incident


def test_the_report_and_a_partial_run(monkeypatch: pytest.MonkeyPatch) -> None:
    false = _seen([replace(RIGHT, graded=FALSE)], [replace(RIGHT, graded=FALSE)], lag=20)
    found = [SCHEDULE, SCHEDULE, false]
    monkeypatch.setattr(ec.wr, "current_arm", lambda: None)
    monkeypatch.setattr(ec.wr, "over_schedules", lambda *_a: (found, 1.0))
    monkeypatch.setattr(ec.wr, "provenance", lambda *_a: {"Code": "abc"})
    published: list[str] = []
    monkeypatch.setattr(ec.wr, "publish", lambda _d, role, *_a: published.append(role))
    md = ec.run(Path("data"), schedules=3, workers=1)
    assert "**No verdict" in md and published == [f"{ec.ROLE}-partial"]
    assert "(2 are withdrawn by the end)" in md
    assert "| final | real faults | 6/38 (15.8%) | 0/38 (0.0%) | 0/38 (0.0%) | 32/38" in md
    assert "| final | false incidents | 0/1 (0.0%) | 0/1 (0.0%) | 1/1 (100.0%) |" in md
    assert "40/41 (97.6%), close enough" in md and "longest 0:20:00" in md
    assert "**Passes.**" in ec.render([SCHEDULE] * 3, {}, whole=True)
    assert ec.main([]) == 1  # all the schedules: the baseline must be reproduced first
