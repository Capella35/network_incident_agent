from __future__ import annotations

from pathlib import Path

import mlflow
import polars as pl
import pytest

from models import ensemble, tune
from tests.models.conftest import FakeScore, logged_study, result_of, use_validation


def test_run_measures_each_member_and_the_union(
    local_mlflow: None, monkeypatch: pytest.MonkeyPatch, normal_with_outage: pl.DataFrame
) -> None:
    studies = {"strict": logged_study(20.0), "loose": logged_study(5.0)}
    monkeypatch.setattr(tune, "feasible_studies", lambda: studies)
    use_validation(monkeypatch, normal_with_outage)
    score = FakeScore(normal_with_outage)
    monkeypatch.setattr(tune.report, "score", score)
    md = ensemble.run(Path())
    assert score.calls == 3  # each member alone, then the union
    names = [line.split("|")[1].strip() for line in md.splitlines()[2:]]
    assert names == ["loose", "strict", "union(loose+strict)"]
    (logged,) = mlflow.search_runs(
        experiment_names=[tune.EXPERIMENT],
        filter_string="tags.role = 'ensemble'",
        output_format="list",
    )
    assert logged.data.tags["data_snapshot"] == "snap"
    assert logged.data.tags["members"].startswith("loose:")
    assert logged.data.metrics["peak_rss_mib"] > 0


@pytest.mark.parametrize(
    "stale",
    [
        {"features_json": '{"other": 1}', "fingerprint": "fp", "match": "features.yaml"},
        {"features_json": None, "fingerprint": "another", "match": "fault schedule"},
    ],
)
def test_score_study_refuses_a_stale_study(
    local_mlflow: None,
    monkeypatch: pytest.MonkeyPatch,
    normal_with_outage: pl.DataFrame,
    stale: dict[str, str | None],
) -> None:
    study = logged_study(5.0, features_json=stale["features_json"])
    use_validation(monkeypatch, normal_with_outage)
    monkeypatch.setattr(
        tune.report, "score", lambda *_a, **_k: (result_of(0, None, 0), stale["fingerprint"])
    )
    with pytest.raises(ValueError, match=str(stale["match"])):
        tune.score_study(Path(), study, tune.load_validation(Path()))


def test_run_needs_two_feasible_members(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    monkeypatch.setattr(tune, "feasible_studies", dict)
    assert ensemble.main(["--data-dir", "unused"]) == 1
    assert "need >= 2 feasible studies" in caplog.text
