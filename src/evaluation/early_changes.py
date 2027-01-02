"""How often does an incident change after it is first shown? (milestone 21, step 1.)

    make early-changes

The live run of `growing_warnings`. An incident on screen **changes** if its root or its fault
category is not the final one, or if it is withdrawn (merged into another); new alarms alone are
counted beside it. Wrong is `warning_rules.errors`, as in milestones 19 and 20.

The limits below were fixed before the first run. `EARLY` was read off milestone 20's table, so
it was chosen on these schedules. No LLM call. SYNTHETIC faults, development schedules on
validation days the models were tuned on (Rule 7): optimistic.
"""

from __future__ import annotations

import sys
from collections import Counter
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from datetime import timedelta
from pathlib import Path

import numpy as np

from classification.label import Labeled
from correlation import explain
from evaluation import growing_warnings as gw
from evaluation import many_schedules as ms
from evaluation import warning_report as wr
from evaluation.ground_truth import Fault
from evaluation.labels import Rate as Share
from evaluation.mesh_bars import Bar, bar_table
from evaluation.warning_report import Incident, Rate

ROLE = "early-changes-development"
WAITS = (0, 10, 20, 30, 60, 120)  # minutes on screen
EARLY = 30

# The limits, fixed 2027-01-02 (milestone 21), each at the interval's cautious end.
MIN_CHANGED = 0.10  # of the incidents first shown, changed by the end
MIN_BETTER = 0.03  # drop in the wrong share of the same incidents, first shown to `EARLY`
MAX_LATE = 0.05  # of the incidents on screen after `EARLY` minutes, changed by the end

# The console knows when an incident opened, not when it was first shown: close enough if this
# share is shown within one interval of opening.
CLOSE, MIN_CLOSE = timedelta(minutes=10), 0.95


@dataclass(frozen=True)
class Version:
    """What one incident said at one time."""

    root: frozenset[str]  # what it says failed
    category: str
    alarms: int
    graded: Incident | None  # None: unclear


@dataclass(frozen=True)
class Seen:
    """One schedule's incidents by ID."""

    at: dict[int, dict[str, Version]]  # after each of `WAITS`
    final: dict[str, Version]
    lag: list[timedelta]  # from opened (the first alarm) to first shown


def version(w: Labeled, faults: Sequence[Fault]) -> Version:
    graded = wr.graded_one(w, faults)
    if w.label is None:
        raise ValueError("an incident has no label")
    return Version(
        frozenset(explain.failed(w.correlated.ranking.root.as_json())),
        w.label.category,
        len(w.correlated.incident.alarm_ids),
        graded,
    )


def measure(loaded: ms.Loaded, seed: int) -> Seen:
    """`seed`'s schedule at live pace. ValueError as `growing_warnings.watched`."""
    screen = gw.Screen(seen={w: {} for w in WAITS})
    final, faults = gw.watched(loaded, seed, screen)
    return seen(screen, final, faults)


def seen(screen: gw.Screen, final: Mapping[str, Labeled], faults: Sequence[Fault]) -> Seen:
    """An incident the days end on before a wait is over counts with its final version."""
    first = screen.seen[WAITS[0]]
    return Seen(
        {
            wait: {i: version(w, faults) for i, w in {**final, **versions}.items()}
            for wait, versions in screen.seen.items()
        },
        {i: version(w, faults) for i, w in final.items()},
        [screen.since[i] - w.correlated.incident.opened_at for i, w in first.items()],
    )


# --- What changed ----------------------------------------------------------------------------

WITHDRAWN, BOTH, ROOT, CATEGORY = "withdrawn", "root and category", "root only", "category only"
KINDS = (ROOT, CATEGORY, BOTH, WITHDRAWN)


def change(then: Version, final: Version | None) -> str | None:
    """Which of `KINDS` `then` still goes through; None if it says what `final` says."""
    if final is None:
        return WITHDRAWN
    root, category = then.root != final.root, then.category != final.category
    if root and category:
        return BOTH
    return ROOT if root else CATEGORY if category else None


def changes(s: Seen, wait: int) -> Counter[str | None]:
    """The changes still to come for the incidents on screen after `wait` minutes."""
    return Counter(change(v, s.final.get(i)) for i, v in s.at[wait].items())


def changed(schedules: Sequence[Seen], wait: int) -> Rate:
    """The share of the incidents on screen after `wait` minutes that still change."""
    table = []
    for s in schedules:
        found = changes(s, wait)
        table.append([found.total() - found[None], found.total()])
    counts = np.array(table, dtype=float)
    some, of = ms.resampled(counts)
    total = counts.sum(axis=0)
    return Rate(float(total[0] / total[1]), *ms.interval(some / of))


Pair = tuple[Incident, Incident]


def same(s: Seen, later: Mapping[str, Version]) -> list[Pair]:
    """The incidents first shown and still there `later`, graded at both times."""
    pairs = ((v.graded, later[i].graded) for i, v in s.at[WAITS[0]].items() if i in later)
    return [(a, b) for a, b in pairs if a is not None and b is not None]


def better(schedules: Sequence[Seen], wait: int) -> Rate:
    """The wrong share after `wait` minutes minus at first, of the same incidents."""
    rows = []
    for s in schedules:
        pairs = same(s, s.at[wait])
        early, late = (sum(p[k].errors.wrong for p in pairs) for k in (0, 1))
        rows.append((early, len(pairs), late, len(pairs)))
    found = ms.estimate(rows)
    return Rate(found.change, *found.change_ci)


def bars(schedules: Sequence[Seen]) -> list[Bar]:
    first, late = changed(schedules, WAITS[0]), changed(schedules, EARLY)
    drop = better(schedules, EARLY)
    return [
        Bar("Change after first shown", f">= {MIN_CHANGED:.0%}", first.text(),
            first.low >= MIN_CHANGED),
        Bar(f"Wrong share of the same incidents, {EARLY} min against first",
            f"<= -{MIN_BETTER * 100:.0f} points", gw.points(drop), drop.high <= -MIN_BETTER),
        Bar(f"Change after {EARLY} min", f"<= {MAX_LATE:.0%}", late.text(),
            late.high <= MAX_LATE),
    ]  # fmt: skip


# --- Report and run --------------------------------------------------------------------------

_MOVES: dict[str, Callable[[bool, bool], bool]] = {
    "wrong to right": lambda early, late: early and not late,
    "right to wrong": lambda early, late: late and not early,
    "wrong at both": lambda early, late: early and late,
    "right at both": lambda early, late: not (early or late),
}


def _by_wait(schedules: Sequence[Seen], wait: int) -> str:
    kinds = sum((changes(s, wait) for s in schedules), Counter[str | None]())
    shown = [(i, v, s) for s in schedules for i, v in s.at[wait].items()]
    graded = [v.graded for _, v, _ in shown if v.graded is not None]
    wrong = Share(sum(g.errors.wrong for g in graded), len(graded)).text()
    grew = sum(i in s.final and v.alarms != s.final[i].alarms for i, v, s in shown)
    cells = " | ".join(Share(kinds[k], len(shown)).text() for k in KINDS)
    return (
        f"| {wait} min | {wrong} | {changed(schedules, wait).text()} | {cells} "
        f"| {Share(grew, len(shown)).text()} |"
    )


def _moves(schedules: Sequence[Seen]) -> list[str]:
    """First shown against after `EARLY` minutes and against final, the same incidents."""
    lines = []
    for name, later in (
        (f"{EARLY} min", [same(s, s.at[EARLY]) for s in schedules]),
        ("final", [same(s, s.final) for s in schedules]),
    ):
        pairs = [p for some in later for p in some]
        for kind, false in (("real faults", False), ("false incidents", True)):
            mine = [(a, b) for a, b in pairs if a.errors.false_incident is false]
            cells = " | ".join(
                Share(sum(of(a.errors.wrong, b.errors.wrong) for a, b in mine), len(mine)).text()
                for of in _MOVES.values()
            )
            lines.append(f"| {name} | {kind} | {cells} |")
    return lines


def render(schedules: Sequence[Seen], source: Mapping[str, str], *, whole: bool) -> str:
    """`whole`: every development schedule was measured; the limits judge nothing less."""
    limits = bars(schedules)
    verdict = "Passes" if all(b.met for b in limits) else "Fails"
    if not whole:
        verdict = "No verdict: not every development schedule was measured"
    lags = [lag for s in schedules for lag in s.lag]
    close = Share(sum(lag <= CLOSE for lag in lags), len(lags))
    enough = close.wrong >= MIN_CLOSE * close.total
    withdrawn = sum(i not in s.final for s in schedules for i in s.at[WAITS[0]])
    lines = [
        "# How often does an incident change after it is first shown? (development)",
        "",
        *(f"- {k}: {v}" for k, v in source.items()),
        "",
        "SYNTHETIC faults, simulated clock. Every live run ended as offline, labels included.",
        "",
        "## The limits",
        "",
        *bar_table(limits),
        "",
        f"**{verdict}.**",
        "",
        "## Changes still to come, by time on screen",
        "",
        f"| On screen | Wrong | Still change | {' | '.join(KINDS)} | Alarms still to come |",
        "|---|---:|---:|---:|---:|---:|---:|---:|",
        *(_by_wait(schedules, w) for w in WAITS),
        "",
        "## The same incidents, first shown against later",
        "",
        f"Of those still there and graded at both times ({withdrawn} are withdrawn by the end). "
        "Real or false as first shown.",
        "",
        f"| Later | As first shown | {' | '.join(_MOVES)} |",
        "|---|---|---:|---:|---:|---:|",
        *_moves(schedules),
        "",
        "## Opened against first shown",
        "",
        f"First shown within {CLOSE.seconds // 60} minutes of opening: {close.text()}, "
        f"{'close enough' if enough else 'too far off'} (at least {MIN_CLOSE:.0%}); "
        f"longest {max(lags)}.",
    ]
    return "\n".join(lines) + "\n"


def run(data_dir: Path, *, schedules: int, workers: int) -> str:
    """Measure the first `schedules` development seeds and log one MLflow run; returns the
    report. ValueError as `warning_report.current_arm` or `measure`; with every seed also as
    `require_baseline`. All of them before any limit is reported."""
    arm, seeds = wr.current_arm(), ms.DEVELOPMENT[:schedules]
    found, peak = wr.over_schedules(data_dir, arm, seeds, workers, measure)
    whole = len(seeds) == len(ms.DEVELOPMENT)
    if whole:
        wr.require_baseline([v.graded for s in found for v in s.final.values() if v.graded])
    md = render(found, wr.provenance(arm, seeds), whole=whole)
    wr.publish(data_dir, ROLE if whole else f"{ROLE}-partial", arm, md, peak)
    return md


def main(argv: list[str] | None = None) -> int:
    return gw.command(run, __doc__, argv)


if __name__ == "__main__":
    sys.exit(main())
