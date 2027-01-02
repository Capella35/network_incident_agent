"""Does rule C beat today's console warnings while an incident grows? (milestone 20, step 1.)

    make growing-warnings

The service's own `Correlator`, with the classifier, gets one interval per 10 minutes on a fake
clock (`live_speed`; no operator, nothing stored). The version of each incident on screen after
each of `WAITS` minutes is graded by its own alarms, root and label
(`warning_report.graded`), and so are the final ones. Before any rule is read, the final
incidents, labels included, must equal the offline ones.

Rule C (`warning_rules.DISAGREEMENT`) is held against today's warnings (`TODAY`) by the limits
below, fixed before the first run, on the version after `JUDGED` minutes. No LLM call.
SYNTHETIC faults, development schedules (C was chosen on them) on validation days the models
were tuned on (Rule 7): optimistic.
"""

from __future__ import annotations

import argparse
import logging
import sys
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, field, replace
from datetime import datetime, timedelta
from pathlib import Path

import numpy as np

from classification.label import Labeled, Labeler, label
from correlation.pipeline import correlate
from correlation.service import Correlator
from evaluation import correlation_report, labels, live_speed, warning_rules
from evaluation import many_schedules as ms
from evaluation import warning_report as wr
from evaluation.ground_truth import Fault
from evaluation.mesh_bars import Bar, bar_table
from evaluation.warning_report import Incident, Rate
from evaluation.warning_rules import DISAGREEMENT, TODAY
from models import cli
from producer import injector, replay

log = logging.getLogger("evaluation.growing_warnings")

ROLE = "growing-warnings-development"
WAITS = (0, 30, 60, 120)  # minutes on screen
JUDGED = 60
FINAL = "final"

# The limits, fixed 2027-01-01 (milestone 20), each at the interval's cautious end.
MIN_RIGHT = 0.50  # of the incidents C marks, wrong
MAX_MISSED = 0.02  # share of the wrong incidents C may mark less of than today's warnings


@dataclass
class Screen:
    """Keeps each incident's version on screen after each of `WAITS` minutes."""

    since: dict[str, datetime] = field(default_factory=dict)
    seen: dict[int, dict[str, Labeled]] = field(default_factory=lambda: {w: {} for w in WAITS})

    def act(self, store: live_speed.MemoryStore) -> None:
        for i, version in store.incidents.items():
            shown_for = store.at - self.since.setdefault(i, store.at)
            for wait, versions in self.seen.items():
                if i not in versions and shown_for >= timedelta(minutes=wait):
                    versions[i] = version

    def close(self, final: Mapping[str, Labeled]) -> None:
        """The days ended before some waits did: the final version stayed on screen."""
        for versions in self.seen.values():
            versions.update({i: w for i, w in final.items() if i not in versions})


@dataclass(frozen=True)
class Grown:
    """One schedule."""

    stages: dict[str, list[Incident]]  # by minutes on screen, then `FINAL`
    kept: int  # incidents shown at first and final
    appeared: int  # of `kept`: C marks the final version but not the first
    disappeared: int


def measure(loaded: ms.Loaded, seed: int) -> Grown:
    """`seed`'s schedule at live pace. ValueError if it does not end as offline."""
    arm, schedule = loaded.job.candidate, ms.prepare(loaded, seed)
    context, end = schedule.context, correlation_report.last_interval(schedule.days)
    inputs = replace(context.inputs, settings=arm.settings)
    labeler = Labeler(loaded.classifiers[arm.classifier], arm.classifier)
    with injector.validation_seed(seed):
        rows = replay.telemetry_for(loaded.job.data_dir, schedule.days, inject=True).rows
    start = rows["interval_start"].min()
    if not isinstance(start, datetime):
        raise ValueError("no telemetry")

    def make(s: live_speed.MemoryStore, clock: Callable[[], datetime]) -> Correlator:
        spec = loaded.detector.package.spec
        return Correlator(
            s, inputs.index, lambda _v: spec, settings=arm.settings, labeler=labeler, clock=clock
        )

    store = live_speed.MemoryStore(rows, inputs.changes, inputs.power, context.field_reports, end)
    screen = Screen()
    lived = live_speed.live(schedule.messages, store, make, start=start, end=end, watcher=screen)
    found = correlate(schedule.messages, inputs, until=end)
    offline = label([(c, inputs) for c in found], context.field_reports, labeler)
    final = live_speed.by_id(lived.final)
    if final != live_speed.by_id(offline):
        raise ValueError(f"seed {seed}: the live incidents do not end as the offline ones")
    screen.close(final)
    return grown(screen, final, schedule.truth.faults)


def grown(screen: Screen, final: Mapping[str, Labeled], faults: Sequence[Fault]) -> Grown:
    stages = {_minutes(w): wr.graded(v.values(), faults) for w, v in screen.seen.items()}
    first = screen.seen[WAITS[0]]
    marks = [(_marked(first[i]), _marked(w)) for i, w in final.items()]
    return Grown(
        stages | {FINAL: wr.graded(final.values(), faults)},
        kept=len(marks),
        appeared=sum(late and not early for early, late in marks),
        disappeared=sum(early and not late for early, late in marks),
    )


def _minutes(wait: int) -> str:
    return f"{wait} min"


def _marked(w: Labeled) -> bool:
    if w.label is None:
        raise ValueError("an incident has no label")
    return DISAGREEMENT in warning_rules.marked(warning_rules.record(w.correlated.ranking, w.label))


# --- C against today's warnings --------------------------------------------------------------


@dataclass(frozen=True)
class Versus:
    today: wr.RuleResult
    mark: wr.RuleResult
    marked: Rate  # C's share of all incidents marked, minus today's
    caught: Rate  # C's share of the wrong incidents marked, minus today's

    def bars(self) -> list[Bar]:
        right, marked, caught = self.mark.right, self.marked, self.caught
        return [
            Bar("C's marked are wrong", f">= {MIN_RIGHT:.0%}", right.text(),
                right.low >= MIN_RIGHT),
            Bar("C marks fewer than today's warnings", "< 0 points", points(marked),
                marked.high < 0),
            Bar("Wrong ones C marks, against today's", f">= -{MAX_MISSED * 100:.0f} points",
                points(caught), caught.low >= -MAX_MISSED),
        ]  # fmt: skip

    @property
    def passes(self) -> bool:
        return all(b.met for b in self.bars())


def points(r: Rate) -> str:
    return f"{r.value * 100:+.1f} [{r.low * 100:+.1f}, {r.high * 100:+.1f}]"


def versus(schedules: Sequence[Sequence[Incident]]) -> Versus:
    """C against today's warnings, paired: both on the same draws of schedules."""

    def count(s: Sequence[Incident], rule: str) -> tuple[int, int]:
        mine = [i for i in s if rule in i.rules]
        return len(mine), sum(i.errors.wrong for i in mine)

    table = np.array(
        [
            [len(s), sum(i.errors.wrong for i in s), *count(s, TODAY), *count(s, DISAGREEMENT)]
            for s in schedules
        ],
        dtype=float,
    )
    drawn = ms.resampled(table)

    def change(of: int, per: int) -> Rate:
        """Column `of + 2` minus column `of`, over column `per`."""
        total = table.sum(axis=0)
        value = (total[of + 2] - total[of]) / total[per]
        return Rate(float(value), *ms.interval((drawn[of + 2] - drawn[of]) / drawn[per]))

    return Versus(
        wr.result(schedules, lambda i: TODAY in i.rules),
        wr.result(schedules, lambda i: DISAGREEMENT in i.rules),
        marked=change(2, 0),
        caught=change(3, 1),
    )


# --- Report and run --------------------------------------------------------------------------


def _caught(some: Sequence[Incident], rule: str) -> str:
    return labels.Rate(sum(rule in i.rules for i in some), len(some)).text()


def render(found: Sequence[Grown], source: Mapping[str, str]) -> str:
    stages = {n: [g.stages[n] for g in found] for n in found[0].stages}
    against = {n: versus(s) for n, s in stages.items()}
    judged = against[_minutes(JUDGED)]
    lines = [
        "# Rule C against today's warnings on growing incidents (development)",
        "",
        *(f"- {k}: {v}" for k, v in source.items()),
        "",
        "SYNTHETIC faults, simulated clock. Every live run ended as offline, labels included.",
        "",
        f"## The limits, {JUDGED} minutes after an incident first appeared",
        "",
        *bar_table(judged.bars()),
        "",
        f"**{'Passes' if judged.passes else 'Fails'}.**",
        "",
        "## By time on screen",
        "",
        "| On screen | Wrong | Rule | Marked | Marked, wrong | Wrong, marked "
        "| Not marked, wrong | Wrong real faults, marked | False incidents, marked |",
        "|---|---:|---|---:|---:|---:|---:|---:|---:|",
    ]
    for n, schedules in stages.items():
        everything = [i for s in schedules for i in s]
        wrong = [i for i in everything if i.errors.wrong]
        real = [i for i in wrong if not i.errors.false_incident]
        false = [i for i in wrong if i.errors.false_incident]
        base = labels.Rate(len(wrong), len(everything)).text()
        for rule, r in ((TODAY, against[n].today), (DISAGREEMENT, against[n].mark)):
            lines.append(
                f"| {n} | {base} | {rule} | {r.marked.text()} | {r.right.text()} "
                f"| {r.caught.text()} | {r.unmarked_wrong.text()} | {_caught(real, rule)} "
                f"| {_caught(false, rule)} |"
            )
    lines += [
        "",
        "| On screen | C marks, minus today's (points) | C catches, minus today's (points) "
        "| All limits |",
        "|---|---:|---:|---|",
        *(
            f"| {n} | {points(v.marked)} | {points(v.caught)} "
            f"| {'met' if v.passes else 'not met'} |"
            for n, v in against.items()
        ),
    ]
    kept = sum(g.kept for g in found)
    appeared = labels.Rate(sum(g.appeared for g in found), kept).text()
    disappeared = labels.Rate(sum(g.disappeared for g in found), kept).text()
    lines += [
        "",
        f"Between first shown and final, C's mark appears on {appeared} incidents and disappears "
        f"from {disappeared}.",
    ]
    return "\n".join(lines) + "\n"


def run(data_dir: Path, *, schedules: int, workers: int) -> str:
    """Measure the first `schedules` development seeds and log one MLflow run; returns the
    report. ValueError as `warning_report.current_arm` or `measure`; with every seed also as
    `require_baseline`. All of them before any rule is reported."""
    arm, seeds = wr.current_arm(), ms.DEVELOPMENT[:schedules]
    found, peak = wr.over_schedules(data_dir, arm, seeds, workers, measure)
    if len(seeds) == len(ms.DEVELOPMENT):
        wr.require_baseline([i for g in found for i in g.stages[FINAL]])
    md = render(found, wr.provenance(arm, seeds))
    wr.publish(data_dir, ROLE, arm, md, peak)
    return md


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawTextHelpFormatter)
    ap.add_argument("--schedules", type=int, default=len(ms.DEVELOPMENT))
    ap.add_argument("--data-dir", type=Path, default=Path("data"))
    ap.add_argument("--workers", type=int, default=ms.WORKERS, help="processes (each ~1 GiB)")
    args = ap.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
    try:
        sys.stdout.write(run(args.data_dir, schedules=args.schedules, workers=args.workers))
    except cli.RUN_ERRORS as exc:
        log.error("%s", exc)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
