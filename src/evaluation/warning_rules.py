"""Does a fixed rule know when the pipeline is wrong? (milestone 19; no LLM call.)

Each rule in `RULES` reads only what is stored with an incident (an `incidents` row) and says
whether to warn about it. Whether the incident is wrong is one definition for every rule,
`errors`: its root, its label, or both. Definition, rules and limits were fixed before any rule
was measured. Ground truth only grades (Rule 6).
"""

from __future__ import annotations

from collections.abc import Callable, Mapping
from dataclasses import dataclass
from typing import Any

from classification.label import Label
from correlation import explain
from correlation.rank import Ranking
from evaluation import labels, metrics

Record = Mapping[str, Any]  # the `incidents` columns the rules read


def no_signature(inc: Record) -> bool:
    """A: no root candidate matches any fault type's signature (the agent's `check_signature`
    supports none)."""
    return all(c["signature"] is None for c in inc["root_candidates"])


def warned(inc: Record) -> bool:
    """B: the console already shows a root or label constraint warning."""
    return bool(inc["constraint_violations"] or inc["label_violations"])


def disagreement(inc: Record) -> bool:
    """C: the classifier's label is not the #1 root's best signature, or that root has none."""
    signature = inc["root_candidates"][0]["signature"]
    return signature is None or signature != inc["fault_category"]


NO_SIGNATURE = "A, no signature"
TODAY = "B, today's warnings"
DISAGREEMENT = "C, disagreement"
RULES: dict[str, Callable[[Record], bool]] = {
    NO_SIGNATURE: no_signature,
    TODAY: warned,
    DISAGREEMENT: disagreement,
}


def marked(inc: Record) -> tuple[str, ...]:
    """The `RULES` that warn about `inc`, in order."""
    return tuple(name for name, rule in RULES.items() if rule(inc))


def record(ranking: Ranking, label: Label) -> Record:
    """What the rules read of an incident not stored in Postgres, as its row would hold it."""
    return {
        "root_candidates": [c.as_json() for c in ranking.candidates],
        "constraint_violations": ranking.violations,
    } | dict(zip(Label.STORED, label.row(), strict=True))


@dataclass(frozen=True)
class Errors:
    """What the pipeline got wrong on one incident."""

    root: bool
    label: bool
    false_incident: bool  # matches no fault: it has no right root, so `root` too

    @property
    def wrong(self) -> bool:
        return self.root or self.label


def errors(inc: Record, grade: metrics.Grade) -> Errors | None:
    """`inc`'s errors against its SYNTHETIC fault; None if the grade is unclear. The root is
    right only if it names exactly what failed (`Fault.rank_in`: a twin is wrong)."""
    if grade.unclear:
        return None
    fault = grade.fault
    top = frozenset(explain.failed(inc["root_candidates"][0]))
    return Errors(
        root=fault is None or top != fault.failed,
        label=inc["fault_category"] != labels.label_of(grade),
        false_incident=fault is None,
    )
