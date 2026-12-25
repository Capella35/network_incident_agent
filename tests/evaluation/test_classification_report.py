"""`evaluation.classification_report`: confusion matrix, violation rate, the gate check, and a whole
run against a champion registered by `models.classify` on hand-written incidents (milestone 4,
step 8)."""

from __future__ import annotations

import dataclasses
from pathlib import Path
from types import SimpleNamespace

import mlflow
import polars as pl
import pytest
from mlflow import MlflowClient

from classification import columns as col
from common import splits
from evaluation import classification_report as cr
from evaluation import labels, report
from models import classify, tracking
from producer import injector
from tests.classification.conftest import TRAIN_TYPES
from tests.evaluation.conftest import labeled_incidents, labeler_output
from tests.models.labeled import NOTHING, fake_labels, validation_frame


def test_the_confusion_matrix_counts_true_against_predicted() -> None:
    labeled = labeled_incidents(["backhaul", "backhaul", "site_power", NOTHING])
    predicted = labeler_output(["backhaul", "site_power", "site_power", "backhaul"])
    counts = cr.confusion(labeled, predicted)
    assert counts == {
        ("backhaul", "backhaul"): 1,
        ("backhaul", "site_power"): 1,
        ("site_power", "site_power"): 1,
        (NOTHING, "backhaul"): 1,
    }
    table = cr.confusion_table(counts)
    header = [c.strip() for c in table[0].strip("|").split("|")]
    backhaul_row = next(line for line in table if line.startswith("| backhaul |"))
    cells = [c.strip() for c in backhaul_row.strip("|").split("|")]
    assert cells[header.index("backhaul")] == "1"
    assert cells[header.index("site_power")] == "1"
    assert cells[header.index("congestion")] == "0"
    assert len(table) == 2 + len(header) - 1  # header, rule, one row per category
    with pytest.raises(ValueError, match="outside the domain"):
        cr.confusion(labeled, predicted.with_columns(pl.lit("renamed").alias(col.CATEGORY)))


def test_the_violation_rate_counts_incidents_with_any_violation() -> None:
    labeled = labeled_incidents(["config_push", "backhaul", "backhaul"])
    predicted = labeler_output(
        ["config_push", "backhaul", "backhaul"], [["no change event", "wrong level"], [], []]
    )
    assert cr.Scored.of(labeled, predicted).violations == labels.Rate(1, 3)


def _scored(wrong: list[str]) -> cr.Scored:
    return cr.Scored.of(labeled_incidents(["backhaul", "backhaul"]), labeler_output(wrong))


def test_the_fallback_table_sets_both_labelers_side_by_side() -> None:
    truth = labeled_incidents(["site_power", "site_power"])
    classified = labeler_output(["config_push", "site_power"], [["no change event"], []])
    fallback = classified.with_columns(
        pl.Series(col.CATEGORY, ["site_power", "site_power"]),
        pl.Series(col.VIOLATIONS, [[], []]),
        pl.Series(col.LABEL_SOURCE, [col.FROM_SIGNATURE, col.FROM_CLASSIFIER]),
    )
    lines = cr.fallback_table(cr.Scored.of(truth, classified), cr.Scored.of(truth, fallback))
    assert "| site_power | 1/2 (50.0%) | 0/2 (0.0%) |" in lines
    assert lines[-1].startswith("Fell back to the signature label: 1 of 2 incidents")


def test_the_report_leaves_the_fallback_out_when_not_given() -> None:
    truth = labeled_incidents(["site_power"])
    scored = cr.Scored.of(truth, labeler_output(["site_power"]))
    assert "B-variant" not in cr.render(scored, scored, truth, {})
    assert col.LABEL_SOURCE not in cr.incidents_csv(truth, scored, scored)


def test_counts_must_equal_the_gates() -> None:
    gated = SimpleNamespace(
        version="1", tags={classify.MISLABELS: "0", classify.BASELINE_MISLABELS: "1"}
    )
    right, one_wrong = _scored(["backhaul", "backhaul"]), _scored(["backhaul", "site_power"])
    cr.require_gated(gated, right, one_wrong)  # type: ignore[arg-type]
    with pytest.raises(ValueError, match="differ from its gate"):
        cr.require_gated(gated, one_wrong, one_wrong)  # type: ignore[arg-type]


@pytest.fixture
def champion(local_mlflow: None, monkeypatch: pytest.MonkeyPatch) -> None:
    """`classifier@champion` v1 registered by a `make classify` run on hand-written incidents
    (the baseline mislabels the 4 real ones; the classifier none); the training schedule as
    `classify` saw it."""
    fake_labels(monkeypatch, validation_frame(baseline_right=False))
    assert classify.main([]) == 0
    schedules = {splits.Split.TRAIN: "train-fp", splits.Split.VALIDATION: "val-fp"}
    monkeypatch.setattr(cr.ground_truth, "fingerprint", lambda _d, split: schedules[split])
    monkeypatch.setattr(cr, "_detector_version", lambda _c: "4")


def test_a_run_logs_the_report_from_the_registered_champion(champion: None) -> None:
    assert cr.main([]) == 0
    (run,) = mlflow.search_runs(
        experiment_names=[report.EXPERIMENT],
        filter_string=f"tags.role = '{cr.ROLE}'",
        output_format="list",
    )
    m = run.data.metrics
    assert (m["mislabels"], m["baseline.mislabels"], m["incidents"]) == (0.0, 4.0, 5.0)
    assert m["violations"] == 0.0 and m["violation_rate"] == 0.0
    assert run.data.tags["classifier_version"] == "1"
    assert run.data.tags["fault_schedule_fingerprint"] == "val-fp"
    assert run.data.tags["validation_schedule"] == "tuning"
    md = mlflow.artifacts.load_text(f"runs:/{run.info.run_id}/report.md")
    assert "| **overall** | 4/5 (80.0%) | 0/5 (0.0%) |" in md
    assert "## Confusion matrix: classifier" in md
    lines = mlflow.artifacts.load_text(f"runs:/{run.info.run_id}/incidents.csv").splitlines()
    header = [col.KEY, labels.LABEL, col.CATEGORY, col.CONFIDENCE, col.VIOLATIONS]
    assert lines[0] == ",".join(
        [*header, "baseline_category", "fallback_category", col.LABEL_SOURCE]
    )
    assert "## Milestone 11 B-variant: the constraint fallback (the stored label)" in md
    assert len(lines) == 1 + len(TRAIN_TYPES) + 1


def test_the_holdout_is_labeled_while_the_champion_is_checked_on_its_tuning_schedule(
    champion: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    tuning = {splits.Split.TRAIN: "train-fp", splits.Split.VALIDATION: "val-fp"}
    monkeypatch.setattr(
        cr.ground_truth,
        "fingerprint",
        lambda _d, split: (
            "hold-fp"
            if injector.holdout_selected() and split is splits.Split.VALIDATION
            else tuning[split]
        ),
    )
    tuned = cr.labels.labeled
    monkeypatch.setattr(
        cr.labels,
        "labeled",
        lambda d, split: dataclasses.replace(tuned(d, split), fault_schedule="hold-fp"),
    )
    MlflowClient().set_model_version_tag(tracking.CLASSIFIER, "1", classify.MISLABELS, "3")
    assert cr.main(["--holdout"]) == 0  # other incidents than the gate's: not compared with it
    (run,) = mlflow.search_runs(experiment_names=[report.EXPERIMENT], output_format="list")
    tags = run.data.tags
    assert tags["validation_schedule"] == "holdout"
    assert (tags["read_fault_schedule"], tags["fault_schedule_fingerprint"]) == (
        "hold-fp",
        "val-fp",
    )
    md = mlflow.artifacts.load_text(f"runs:/{run.info.run_id}/report.md")
    assert "holdout schedule" in md and "classifier tuned on validation val-fp" in md


def test_a_champion_scored_on_other_data_is_refused(
    champion: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(cr.ground_truth, "fingerprint", lambda _d, _s: "another")
    monkeypatch.setattr(
        cr.labels, "labeled", lambda *_a: pytest.fail("labeled before the cheap refusal")
    )
    with pytest.raises(ValueError, match="scored on other data"):
        cr.run(Path())


def test_a_detector_changed_while_labeling_is_refused(
    champion: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(cr, "_detector_version", lambda _c: "5")
    with pytest.raises(ValueError, match="scored on other data"):
        cr.run(Path())
    monkeypatch.setattr(classify, "scored_where", lambda *_a: True)  # the registry said 5
    with pytest.raises(ValueError, match="changed: run again"):
        cr.run(Path())


def test_a_champion_whose_gate_counted_otherwise_is_refused(champion: None) -> None:
    MlflowClient().set_model_version_tag(tracking.CLASSIFIER, "1", classify.MISLABELS, "3")
    with pytest.raises(ValueError, match="differ from its gate"):
        cr.run(Path())


def test_no_champion_is_a_one_line_error(local_mlflow: None) -> None:
    assert cr.main([]) == 1


def test_no_detector_champion_is_named(local_mlflow: None) -> None:
    with pytest.raises(ValueError, match="make promote"):
        cr._detector_version(MlflowClient())
