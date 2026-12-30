from __future__ import annotations

import dataclasses
from pathlib import Path
from typing import Any

import mlflow
import polars as pl
import pytest
from pydantic import ValidationError

from correlation.config import Settings
from correlation.rank import Inputs
from evaluation import correlation_report as cr
from evaluation import correlation_tuning as ct
from evaluation import report
from tests.correlation.conftest import SETTINGS
from tests.evaluation.conftest import DAY, INDEX
from tests.factories import SOURCES

OBJECTIVE = "root_first_rate"
GRID = ct.Grid.model_validate(
    {
        "budget": {"max_points": 50, "timeout_s": 60},
        "objective": "root_first_rate",
        "window": [1, 3, 6],
        "settle": [3, 6],
        "signature_weight": [1.0, 2.0],
    }
)


def _result(
    *, false: int, multi: int, first: int, faults: int = 4, splits: int = 0
) -> cr.CorrelationResult:
    counts = cr.Counts(
        incidents=multi, multi_cell=multi, root_first=first, faults=faults, splits=splits
    )
    return cr.CorrelationResult((DAY,), 10, multi + false, false, counts, {}, ())


def _point(window: int, settle: int, **kw: Any) -> ct.Point:
    s = SETTINGS.model_copy(update={"window": window, "settle": settle})
    return ct.Point(s, _result(**kw))


def test_points_skip_invalid_settle_and_keep_grid_order() -> None:
    got = [(s.window, s.settle, s.weights.signature) for s in ct.points(GRID, SETTINGS)]
    assert got == [
        (1, 3, 1.0),
        (1, 3, 2.0),
        (1, 6, 1.0),
        (1, 6, 2.0),
        (3, 3, 1.0),
        (3, 3, 2.0),
        (3, 6, 1.0),
        (3, 6, 2.0),
        (6, 6, 1.0),
        (6, 6, 2.0),
    ]  # (6, 3) is not a valid Settings: an alarm inside the window would find it settled
    assert all(s.weights.coverage == SETTINGS.weights.coverage for s in ct.points(GRID, SETTINGS))


def test_best_is_the_feasible_highest_root_rate_then_fewest_splits_then_simplest() -> None:
    infeasible = _point(1, 6, false=20, multi=10, first=10)  # 20/day over the cap
    good = _point(3, 6, false=1, multi=10, first=9, splits=2)
    same_rate_fewer_splits = _point(6, 6, false=1, multi=10, first=9, splits=1)
    worse = _point(1, 6, false=0, multi=10, first=5)
    assert (
        ct.best([infeasible, good, same_rate_fewer_splits, worse], 1.0, OBJECTIVE)
        is same_rate_fewer_splits
    )
    tie = _point(2, 6, false=1, multi=10, first=9, splits=2)
    assert ct.best([good, tie], 1.0, OBJECTIVE) is tie  # the smaller window
    assert ct.best([infeasible], 1.0, OBJECTIVE) is None
    assert (
        ct.best([_point(1, 6, false=0, multi=0, first=0)], 1.0, OBJECTIVE) is None
    )  # no multi-cell


def test_search_stops_at_the_point_budget(monkeypatch: pytest.MonkeyPatch) -> None:
    seen: list[Settings] = []

    def fake(_p: cr.Prepared, s: Settings) -> cr.CorrelationResult:
        seen.append(s)
        return _result(false=0, multi=1, first=1)

    monkeypatch.setattr(cr, "correlated_with", fake)
    candidates = ct.points(GRID, SETTINGS)
    got = ct.search(None, candidates, ct.Budget(max_points=3, timeout_s=60))  # type: ignore[arg-type]
    assert [p.settings for p in got] == candidates[:3] == seen


def test_search_stops_at_the_time_budget(monkeypatch: pytest.MonkeyPatch) -> None:
    clock = iter(range(0, 1000, 10))  # every reading 10 s later
    monkeypatch.setattr(cr, "correlated_with", lambda _p, _s: _result(false=0, multi=1, first=1))
    got = ct.search(
        None,  # type: ignore[arg-type]
        ct.points(GRID, SETTINGS),
        ct.Budget(max_points=50, timeout_s=25),
        clock=lambda: next(clock),
    )
    # Readings: start 0; then one budget check per point (10, 20); the third check reads 30 > 25
    # and stops.
    assert len(got) == 2


def test_points_refuse_a_weight_the_settings_refuse() -> None:
    bad = GRID.model_copy(update={"signature_weight": [float("inf")]})
    with pytest.raises(ValidationError, match="finite number"):
        ct.points(bad, SETTINGS)


def test_a_point_without_matched_faults_never_wins_a_split_tie() -> None:
    no_faults = _point(1, 6, false=0, multi=4, first=4, faults=0)
    real = _point(3, 6, false=0, multi=4, first=4, faults=4, splits=1)
    assert ct.best([no_faults, real], 1.0, OBJECTIVE) is real


def test_run_logs_the_grid_and_the_chosen_point(
    local_mlflow: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    prepared = cr.Prepared(
        champion_version="1",
        fault_schedule="f" * 64,
        promoted_schedule="f" * 64,
        snapshot="s" * 64,
        days=(DAY,),
        m2_false_per_day=0.5,
        messages=(),
        faults=(),
        outcomes=(),
        sources=SOURCES,
        inputs=Inputs(INDEX, pl.DataFrame(), (), SETTINGS, ()),
    )
    monkeypatch.setattr(cr, "prepare", lambda _d: prepared)
    rate = {1: 5, 6: 9}  # window 6 ranks better
    monkeypatch.setattr(
        cr,
        "correlated_with",
        lambda _p, s: _result(false=0, multi=10, first=rate.get(s.window, 7)),
    )
    monkeypatch.setattr(ct, "load_grid", lambda: GRID)
    md = ct.run(Path("data"))
    assert "chosen: window 6, settle 6, signature weight 1" in md
    (logged,) = mlflow.search_runs(experiment_names=[report.EXPERIMENT], output_format="list")
    assert logged.data.tags["role"] == ct.ROLE
    assert logged.data.metrics["points"] == len(ct.points(GRID, SETTINGS))
    assert logged.data.metrics["chosen.correlation.overall.root_first_rate"] == 0.9
    assert '"window":6' in logged.data.params["chosen"]


def test_render_marks_feasibility_and_the_chosen_point() -> None:
    a = _point(1, 6, false=2, multi=4, first=4)
    b = _point(3, 6, false=0, multi=4, first=3, splits=1)
    md = ct.render([a, b], b, 1.0)
    assert "| 1 | 6 | 1 | 6 | 2.00 | 4 | 100.0% | 0.0% | 0.0% | 0.0% | n/a | no |  |" in md
    assert "| 3 | 6 | 1 | 4 | 0.00 | 4 | 75.0% | 0.0% | 0.0% | 25.0% | n/a | yes | **yes** |" in md


def test_the_shipped_grid_loads() -> None:
    grid = ct.load_grid()
    assert ct.points(grid, SETTINGS)


def test_best_can_maximize_the_fault_level_rate() -> None:
    fragmenting = _point(1, 6, false=0, multi=10, first=9)  # many incidents, high incident rate
    whole = _point(6, 6, false=0, multi=4, first=3)
    fragmenting = ct.Point(
        fragmenting.settings,
        dataclasses.replace(
            fragmenting.result,
            overall=dataclasses.replace(
                fragmenting.result.overall, multi_faults=4, multi_faults_first=2
            ),
        ),
    )
    whole = ct.Point(
        whole.settings,
        dataclasses.replace(
            whole.result,
            overall=dataclasses.replace(whole.result.overall, multi_faults=4, multi_faults_first=3),
        ),
    )
    assert ct.best([fragmenting, whole], 1.0, "root_first_rate") is fragmenting
    assert ct.best([fragmenting, whole], 1.0, "fault_root_first_rate") is whole
