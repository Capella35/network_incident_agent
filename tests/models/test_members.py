"""A rule member's train-schedule fit (milestones 11 and 12), on hand-written frames."""

from __future__ import annotations

from pathlib import Path
from typing import Any

import mlflow
import polars as pl
import pytest
from mlflow import MlflowClient

from common import splits
from evaluation import metrics
from models import detectors, members, tracking
from streaming import features
from tests.models.conftest import DAY, REFERENCE, normal_rows, result_of, to_features

CFG = detectors.load_config()
NAME = "latency"
P = CFG.members[NAME]


def _train(values: list[float]) -> members.Train:
    """Training features whose first rows have the rule's feature at `values`, the rest none."""
    frame = to_features(normal_rows(n_intervals=10))
    column = pl.Series(
        P.feature, [*values, *[None] * (frame.height - len(values))], dtype=pl.Float64
    )
    frame = frame.with_columns(column)
    return members.Train(frame, frame.head(0).select("cell_id", "interval_start"), [DAY], "s")


def _false_per_alarm(_d: Path, alarms: pl.DataFrame, **kw: Any) -> tuple[metrics.Result, str]:
    """Every alarm is a false incident (one day), on the train split."""
    assert kw["split"] is splits.Split.TRAIN
    return result_of(0, None, alarms.height), "train-fp"


def test_thresholds_run_from_the_highest_down() -> None:
    grid = members.thresholds(P)
    low, high, points = P.grid
    assert (grid[0], grid[-1], len(grid)) == (high, low, points)
    assert grid == sorted(grid, reverse=True)


def test_fit_is_the_lowest_threshold_before_the_member_first_goes_over_budget(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(members.report, "score", _false_per_alarm)
    f = members.fit(Path(), detectors.rule(NAME, CFG), _train([15.2, 10.0]))
    assert f.threshold == 15.5  # 15.0 lets the 15.2 row alarm: 1 false incident a day > 0.5
    assert list(f.scanned)[-1] == 15.0  # the scan stopped there
    assert f.fault_schedule == "train-fp"


def test_no_threshold_within_budget_logs_nothing(
    local_mlflow: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(members.report, "score", _false_per_alarm)
    assert members.fit(Path(), detectors.rule(NAME, CFG), _train([25.0])).threshold is None
    _champion_zscore()
    monkeypatch.setattr(members, "load_train", lambda _d: _train([25.0]))
    with pytest.raises(ValueError, match="every threshold over"):
        members.run(Path(), NAME)
    with pytest.raises(ValueError, match="no member fit"):
        members.latest(NAME)


def _champion_zscore() -> None:
    """A z-score package registered as the detector champion (a threshold nothing reaches)."""
    with tracking.start_run(tracking.EXPERIMENT, run_name="champion"):
        tuned = tracking.Tuned(detectors.build("zscore", CFG), 1e9, CFG.alarm)
        uri = tracking.log_package(tuned, features.Spec(features.load_config(), REFERENCE))
    tracking.register(MlflowClient(), tracking.MODEL, uri, {}, replaces=None)


def test_run_logs_the_fit_and_the_union_on_the_train_schedule(
    local_mlflow: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    _champion_zscore()
    monkeypatch.setattr(members.report, "score", _false_per_alarm)
    monkeypatch.setattr(members, "load_train", lambda _d: _train([15.2]))
    md = members.run(Path(), NAME)
    assert "Threshold fit: 15.5" in md
    assert "| union |" in md and "Union, by fault type" in md
    run = members.latest(NAME)
    assert run.data.tags["split"] == str(splits.Split.TRAIN)
    assert run.data.tags["fault_schedule_fingerprint"] == "train-fp"
    assert run.data.metrics["member_false_incidents_per_day"] == 0.0
    assert tracking.load_tuned(run.info.run_id).threshold == 15.5
    assert mlflow.get_run(run.info.run_id).data.metrics["peak_rss_mib"] > 0

    monkeypatch.delattr(detectors, "Rule")  # a class removed since the fit was pickled
    with pytest.raises(ValueError, match="fit by older code"):
        members.latest(NAME)
