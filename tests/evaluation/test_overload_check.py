"""`evaluation.overload_check` on hand-written load ratios."""

from __future__ import annotations

from collections.abc import Mapping

import polars as pl

from evaluation.overload_check import OverloadCheck, check
from tests.evaluation.conftest import fault, t

CELLS = ("CELL-1-1", "CELL-1-2", "CELL-2-1")
JAM = fault("J", "congestion", CELLS, 10, 14)


def _rows(ratios: Mapping[str, list[float | None]]) -> pl.DataFrame:
    """Each cell's load ratio from interval 10 on."""
    return pl.DataFrame(
        [
            {"cell_id": c, "interval_start": t(10 + k), "load_ratio": r}
            for c, series in ratios.items()
            for k, r in enumerate(series)
        ]
    )


NORMAL = _rows({c: [0.5] * 4 for c in CELLS})


def test_half_the_cells_at_capacity_long_enough_is_an_overload() -> None:
    full, busy = [1.0, 1.0, 1.0, 0.9], [0.8] * 4
    two = _rows({CELLS[0]: full, CELLS[1]: full, CELLS[2]: busy})
    assert check(two, NORMAL, [JAM]) == OverloadCheck(1, 1, 0)
    one = _rows({CELLS[0]: full, CELLS[1]: busy, CELLS[2]: busy})
    assert check(one, NORMAL, [JAM]) == OverloadCheck(1, 0, 0)
    short = [1.0, 1.0, None, 0.9]  # a data gap is no evidence of an overload
    assert check(_rows({c: short for c in CELLS}), NORMAL, [JAM]).overloaded == 0


def test_only_overload_types_are_counted_and_only_in_their_window() -> None:
    full = _rows({c: [1.0] * 4 for c in CELLS})
    outage = fault("O", "cell_outage", CELLS, 10, 14)
    later = fault("L", "congestion", CELLS, 12, 16)  # two intervals of it have telemetry
    assert check(full, NORMAL, [outage, later]) == OverloadCheck(1, 0, 0)


def test_carrying_more_than_capacity_and_normal_traffic_is_counted() -> None:
    normal = _rows({CELLS[0]: [0.5, 1.2, 1.2, 0.5]})
    carried = _rows({CELLS[0]: [1.1, 1.2, 1.3, 1.0]})  # over, its usual load, over, full
    assert check(carried, normal, []) == OverloadCheck(0, 0, 2)
