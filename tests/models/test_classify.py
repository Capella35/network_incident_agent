"""`models.classify`: the tuning config, the gate, and a whole run on hand-written labeled
incidents: baseline and study runs in MLflow, registration or a recorded refusal (milestone 4,
step 4)."""

from __future__ import annotations

from pathlib import Path
from types import SimpleNamespace

import mlflow
import optuna
import polars as pl
import pytest
from mlflow import MlflowClient

from classification import columns as col
from common import splits
from common.domain import load_domain
from evaluation import labels
from models import classify, cli, tracking
from tests.classification.conftest import TRAIN_TYPES, frame, row, training

NOTHING = load_domain().no_fault()


def test_config_has_a_range_per_parameter_and_suggests_its_type() -> None:
    cfg = classify.load_config()
    trial = optuna.trial.FixedTrial(
        {"max_depth": 3, "n_rounds": 20, "learning_rate": 0.1, "min_child_weight": 1.0}
        | {"max_tfidf_terms": 0, "no_fault_below": 0.4}
    )
    params = classify.suggest(trial, cfg.search)
    assert (params.max_depth, params.max_tfidf_terms, params.no_fault_below) == (3, 0, 0.4)
    with pytest.raises(ValueError, match="one range per classifier parameter"):
        classify.Config(seed=1, budget=cfg.budget, search={"max_depth": cfg.search["max_depth"]})
    with pytest.raises(ValueError, match="low <= high"):
        classify.Range(low=0.0, high=1.0, log=True)
    with pytest.raises(ValueError, match="a step on a log scale"):
        classify.Range(low=0.1, high=1.0, log=True, step=0.1)
    stepped = {**cfg.search, "max_depth": classify.Range(low=1, high=4, step=1)}
    with pytest.raises(ValueError, match="only on float parameters"):
        classify.Config(seed=1, budget=cfg.budget, search=stepped)
    fractional = {**cfg.search, "n_rounds": classify.Range(low=0.5, high=300, log=True)}
    with pytest.raises(ValueError, match="whole-number bounds"):
        classify.Config(seed=1, budget=cfg.budget, search=fractional)
    # the no_fault threshold's grid starts at 0: the rule can be switched off
    assert cfg.search["no_fault_below"].low == 0.0 and cfg.search["no_fault_below"].step


def _mislabels(wrong: int, total: int = 10) -> labels.Mislabels:
    return labels.Mislabels(labels.Rate(wrong, total), {})


@pytest.mark.parametrize(
    ("candidate", "incumbent", "promote", "why"),
    [
        (2, None, True, "fewer than the signature baseline's 3"),
        (3, None, False, "not fewer than the signature baseline's 3"),
        (4, 1, False, "baseline"),
        (2, 2, False, "not fewer than the champion's 2"),
        (1, 2, True, "fewer than the signature baseline's 3"),
    ],
)
def test_gate_needs_fewer_mislabels_than_the_baseline_and_the_champion(
    candidate: int, incumbent: int | None, promote: bool, why: str
) -> None:
    verdict = classify.gate(_mislabels(candidate), _mislabels(3), incumbent)
    assert verdict.promote is promote
    assert why in verdict.reason


def test_the_champion_compares_only_when_scored_on_the_same_data() -> None:
    tags = {k: "x" for k in classify._SCORED_ON}
    scored = SimpleNamespace(tags={**tags, "validation.mislabels": "5"})  # a registered version
    assert classify.incumbent_mislabels(scored, tags) == 5  # type: ignore[arg-type]
    other_detector = {**tags, "detector_version": "2"}
    assert classify.incumbent_mislabels(scored, other_detector) is None  # type: ignore[arg-type]
    assert classify.incumbent_mislabels(None, tags) is None


def _validation(*, baseline_right: bool) -> pl.DataFrame:
    """One incident per trained type plus a false one (weak matches). Unless `baseline_right`,
    the top candidate's signature names another type, so the baseline mislabels them."""
    signature = {} if baseline_right else {col.ROOT_SIGNATURE: "congestion"}
    rows = [row(f"V-{f}", f, **signature) for f in TRAIN_TYPES]
    weak = {col.match_column("site_power"): 0.1, col.ROOT_SIGNATURE: None}
    return frame([*rows, row("V-false", "site_power", **weak)])


def fake_labels(monkeypatch: pytest.MonkeyPatch, validation: pl.DataFrame) -> None:
    x, y = training()
    truth = [*TRAIN_TYPES, NOTHING]
    by_split = {
        splits.Split.TRAIN: labels.Labeled(
            splits.Split.TRAIN, x.with_columns(pl.Series(labels.LABEL, y)), "4", "train-fp"
        ),
        splits.Split.VALIDATION: labels.Labeled(
            splits.Split.VALIDATION,
            validation.with_columns(pl.Series(labels.LABEL, truth)),
            "4",
            "val-fp",
        ),
    }
    monkeypatch.setattr(classify.labels, "labeled", lambda _d, split: by_split[split])
    monkeypatch.setattr(
        classify.data_prep, "require_processed_days", lambda _d, split: splits.days(split)[:1]
    )
    monkeypatch.setattr(classify.data_prep, "snapshot", lambda *_a: "snap")
    small = classify.load_config().model_copy(
        update={"budget": classify.Budget(n_trials=3, timeout_s=60)}
    )
    monkeypatch.setattr(classify, "load_config", lambda: small)


def _run(role: str) -> mlflow.entities.Run:
    (run,) = mlflow.search_runs(
        experiment_names=[classify.EXPERIMENT],
        filter_string=f"tags.role = '{role}'",
        output_format="list",
    )
    return run


def test_a_run_beating_the_baseline_is_registered_as_champion(
    local_mlflow: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    fake_labels(monkeypatch, _validation(baseline_right=False))
    assert classify.main([]) == 0
    baseline, study = _run("baseline"), _run("study")
    assert baseline.data.metrics["mislabels"] == 4.0  # every real incident named congestion
    assert baseline.data.metrics["mislabel_rate_site_power"] == 1.0
    assert study.data.metrics["mislabels"] == 0.0
    assert study.data.metrics["trials"] == 3
    assert study.data.tags["verdict"] == "registered"
    assert study.data.tags["detector_version"] == "4"
    assert study.data.tags["fault_schedule_fingerprint"] == "val-fp"
    client = MlflowClient()
    champion = tracking.champion(client, classify.MODEL)
    assert champion is not None and champion.tags["validation.baseline_mislabels"] == "4"
    assert champion.tags["study"] == study.info.run_id
    # the registered model labels what the study scored
    loaded = mlflow.pyfunc.load_model(f"models:/{classify.MODEL}@{tracking.ALIAS}")
    out = pl.from_pandas(loaded.predict(_validation(baseline_right=False).to_pandas()))
    assert out[col.CATEGORY].to_list() == [*TRAIN_TYPES, NOTHING]
    # the same numbers again do not beat the champion: refused, the champion stays
    decision = classify.run(Path())
    assert not decision.registered and "not fewer than the champion's 0" in decision.report
    current = tracking.champion(client, classify.MODEL)
    assert current is not None and str(current.version) == "1"


def test_a_run_not_beating_the_baseline_is_refused_and_recorded(
    local_mlflow: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    fake_labels(monkeypatch, _validation(baseline_right=True))
    assert classify.main([]) == cli.REFUSED
    study = _run("study")
    assert study.data.tags["verdict"] == "refused"
    assert "Not registered" in mlflow.artifacts.load_text(
        f"runs:/{study.info.run_id}/classification.md"
    )
    assert tracking.champion(MlflowClient(), classify.MODEL) is None


def test_a_changed_champion_detector_between_splits_is_refused(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    x, _ = training()
    monkeypatch.setattr(
        classify.labels,
        "labeled",
        lambda _d, split: labels.Labeled(
            split, x, "4" if split is splits.Split.TRAIN else "5", "fp"
        ),
    )
    assert classify.main([]) == 1
