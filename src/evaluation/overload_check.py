"""Whether injected overloads are real ones (milestone 15, specs/00-overview.md part B): read from
the telemetry the system sees, not from the injector's own draw.

- An **overload** fault (`injector.TypeParams.overload`) must hold at least its share of the root's
  cells at capacity for at least its number of intervals. A cell at capacity shows a load ratio of
  1: it carries no more (`injector.inject`).
- No cell may carry more than its MODELED capacity, or its normal traffic if that is higher,
  whatever the faults.

SYNTHETIC faults, evaluation only (Rule 6). The counts are a check on the simulation, never a
score of the detector.
"""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass

import polars as pl

from evaluation.ground_truth import Fault
from producer import injector

_ROUNDING = 1e-9  # relative: a load ratio is a quotient of floats
_KEY = ("cell_id", "interval_start")


@dataclass(frozen=True)
class OverloadCheck:
    faults: int = 0  # overload faults
    overloaded: int = 0  # of them, the ones that meet their definition
    over_limit: int = 0  # cell-intervals carrying more than they can

    def __add__(self, other: OverloadCheck) -> OverloadCheck:
        return OverloadCheck(
            self.faults + other.faults,
            self.overloaded + other.overloaded,
            self.over_limit + other.over_limit,
        )


def check(rows: pl.DataFrame, normal: pl.DataFrame, faults: Sequence[Fault]) -> OverloadCheck:
    """`rows` (injected) and `normal` (the same days without faults) hold `cell_id`,
    `interval_start` and `load_ratio` (null in a data gap)."""
    types = injector.load_config().types
    found = []
    for f in faults:
        if overload := types[f.fault_type].overload:
            window = rows.filter(
                pl.col("cell_id").is_in(f.cells),
                pl.col("interval_start").is_between(f.onset, f.end, closed="left"),
            ).with_columns(pl.col("load_ratio").fill_null(0.0) * (1 + _ROUNDING))
            per_cell = window.group_by("cell_id").agg("load_ratio")["load_ratio"].to_list()
            found.append(overload.met_by(per_cell))
    usual = normal.select(*_KEY, pl.col("load_ratio").alias("_usual"))
    limit = pl.max_horizontal(pl.lit(1.0), "_usual") * (1 + _ROUNDING)
    over = rows.join(usual, on=_KEY, how="left").filter(pl.col("load_ratio") > limit)
    return OverloadCheck(len(found), sum(found), over.height)


def render(c: OverloadCheck) -> list[str]:
    return [
        "",
        "## Are the injected overloads real? (a check on the simulation, not a score)",
        "",
        f"- Overload faults that reach their cells' capacity as defined: {c.overloaded}/{c.faults}",
        f"- Cell-intervals carrying more than the capacity or the normal traffic: {c.over_limit}",
    ]
