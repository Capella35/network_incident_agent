from __future__ import annotations

from dataclasses import replace
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import mlflow
import polars as pl
import pytest
from mlflow import MlflowClient

from common import splits
from common.domain import load_domain
from evaluation import classification_report as cr
from evaluation import correlation_report, final_eval, labels, metrics
from evaluation.metrics import Median
from models import cli
from tests.evaluation.conftest import DAY, labeled_incidents, labeler_output
from tests.evaluation.test_labels import SCHEDULE, fake_pipeline

TEST = splits.Split.TEST
VALIDATION = splits.Split.VALIDATION


@pytest.mark.parametrize(
    ("case", "refused"),
    [
        ((VALIDATION, False, "abc+dirty", 3, None), None),  # validation: always allowed
        ((TEST, False, "abc", 0, None), "only with --final-eval"),
        ((TEST, True, "abc+dirty", 0, None), "commit first"),
        ((TEST, True, "unknown", 0, None), "commit first"),
        ((TEST, True, "abc", 1, None), "already scored"),
        ((TEST, True, "abc", 1, "fixed a crash"), None),
        ((TEST, True, "abc", 0, None), None),
    ],
)
def test_the_test_weeks_are_scored_once_from_a_clean_commit(
    case: tuple[splits.Split, bool, str, int, str | None], refused: str | None
) -> None:
    split, flag, code, earlier, rerun = case

    def check() -> None:
        final_eval.require_allowed(split, final_eval=flag, code=code, earlier=earlier, rerun=rerun)

    if refused is None:
        check()
    else:
        with pytest.raises(cli.RefusedError, match=refused):
            check()


def test_earlier_runs_counts_only_that_splits_runs(local_mlflow: None) -> None:
    assert final_eval.earlier_runs(TEST) == 0  # no experiment yet
    for split in (VALIDATION, TEST, VALIDATION):
        with final_eval.tracking.start_run(final_eval.EXPERIMENT, run_name="r"):
            mlflow.set_tags({"split": str(split), "role": final_eval.ROLE})
    with final_eval.tracking.start_run(final_eval.EXPERIMENT, run_name="other"):
        mlflow.set_tags({"split": str(TEST), "role": "agent-eval"})  # another role: not counted
    assert (final_eval.earlier_runs(TEST), final_eval.earlier_runs(VALIDATION)) == (1, 2)
    with final_eval.tracking.start_run(final_eval.EXPERIMENT, run_name="deleted") as gone:
        mlflow.set_tags({"split": str(TEST), "role": final_eval.ROLE})
    MlflowClient().delete_run(gone.info.run_id)
    assert final_eval.earlier_runs(TEST) == 2  # a deleted run still counts


def _detection(*, detected: int, false: int = 0, delay: float | None = 1) -> metrics.Result:
    summary = metrics.Summary(
        faults=10, unobservable=0, detected=detected, delay=Median(delay, 0, 2)
    )
    return metrics.Result((DAY,), summary, {}, detected + false, false, ())


def _scored(
    *,
    detected: int = 9,
    m2_false: int = 0,
    delay: float | None = 1,
    corr_false: int = 0,
    root_first: int = 4,
    wrong: int = 0,
) -> final_eval.Scored:
    counts = correlation_report.Counts(incidents=5, alarms=20, multi_cell=5, root_first=root_first)
    correlation = correlation_report.CorrelationResult(
        (DAY,), 20, 5 + corr_false, corr_false, counts, {}, ()
    )
    truth = ["backhaul"] * 10
    incidents = labeled_incidents(truth)
    classifier = cr.Scored.of(incidents, labeler_output(["site_power"] * wrong + truth[wrong:]))
    signature = cr.Scored.of(incidents, labeler_output(truth))
    scoring = labels.Scoring("7", SimpleNamespace(), pl.DataFrame(), SCHEDULE)  # type: ignore[arg-type]
    detection = final_eval.Detection(
        scoring,
        _detection(detected=detected, false=m2_false, delay=delay),
        _detection(detected=5),
    )
    return final_eval.Scored(VALIDATION, detection, correlation, incidents, classifier, signature)


def _met(s: final_eval.Scored) -> list[bool | None]:
    return [b.met for b in final_eval.bars(s)]


def test_every_bar_is_met_at_or_inside_its_limit() -> None:
    # 9/10 detected, delay 2, 1 false/day, root 4/5, 1 of 10 mislabeled: each bar exactly met
    s = _scored(detected=9, delay=2, corr_false=1, m2_false=1, root_first=4, wrong=1)
    assert _met(s) == [True, True, True, True, True, None, True, None]


def test_every_bar_is_missed_just_outside_its_limit() -> None:
    s = _scored(detected=8, delay=None, corr_false=2, m2_false=2, root_first=3, wrong=2)
    assert _met(s) == [False, False, False, False, False, None, False, None]


def test_the_report_puts_the_bars_first_with_the_numbers_behind_them() -> None:
    md = final_eval.render(_scored(detected=8), {"Split": "validation"})
    assert md.startswith("# Final evaluation: validation weeks\n\n- Split: validation")
    assert "| Faults detected >= 90% | 8/10 (80.0%) | **no** |" in md
    assert "| Champion vs z-score baseline (faults detected) | 8 vs 5 of 10 | reported |" in md
    for section in ("# Detection per fault type", "# Correlation:", "# Classification:"):
        assert section in md


def _fake_run_inputs(monkeypatch: pytest.MonkeyPatch, code: str = "abc123") -> None:
    models = final_eval.Models(SimpleNamespace(), SimpleNamespace(), "v1")  # type: ignore[arg-type]
    monkeypatch.setattr(final_eval, "current_models", lambda _d: models)
    monkeypatch.setattr(
        final_eval, "score", lambda _d, split, _m, **_k: replace(_scored(), split=split)
    )
    monkeypatch.setattr(
        final_eval, "tags_of", lambda _d, s, _m: {"split": str(s.split), "code_version": code}
    )
    monkeypatch.setattr(final_eval, "provenance", lambda tags, _r: {"Split": tags["split"]})
    monkeypatch.setattr(final_eval.tracking, "code_version", lambda: code)


def _runs(split: splits.Split) -> list[Any]:
    return list(
        mlflow.search_runs(
            experiment_names=[final_eval.EXPERIMENT],
            filter_string=f"tags.split = '{split}'",
            output_format="list",
        )
    )


def test_a_run_logs_the_report_metrics_and_artifacts(
    local_mlflow: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    _fake_run_inputs(monkeypatch)
    md = final_eval.run(Path("data"), VALIDATION)
    (run,) = _runs(VALIDATION)
    m = run.data.metrics
    assert (m["detected"], m["baseline.detected"], m["classification.mislabels"]) == (9, 5, 0)
    assert m["correlation.false_per_day"] == 0 and "peak_rss_mib" in m
    files = {a.path for a in MlflowClient().list_artifacts(run.info.run_id)}
    assert files == {
        "report.md",
        "champion_fault_outcomes.csv",
        "baseline_fault_outcomes.csv",
        "misranks.csv",
        "incidents.csv",
    }
    assert md.startswith("# Final evaluation: validation weeks")


def test_a_second_test_run_needs_a_reason_and_logs_it(
    local_mlflow: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    _fake_run_inputs(monkeypatch)
    final_eval.run(Path("data"), TEST, final_eval=True)
    with pytest.raises(cli.RefusedError, match="already scored"):
        final_eval.run(Path("data"), TEST, final_eval=True)
    final_eval.run(Path("data"), TEST, final_eval=True, rerun="the MLflow server died")
    reasons = sorted(r.data.tags.get("rerun_reason", "-") for r in _runs(TEST))
    assert reasons == ["-", "the MLflow server died"]


def test_a_failed_test_attempt_counts_as_touching_the_test_weeks(
    local_mlflow: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    _fake_run_inputs(monkeypatch)
    scored = final_eval.score

    def crash(*_a: object, **_k: object) -> final_eval.Scored:
        raise ValueError("over the memory budget")

    monkeypatch.setattr(final_eval, "score", crash)
    with pytest.raises(ValueError, match="memory budget"):
        final_eval.run(Path("data"), TEST, final_eval=True)
    monkeypatch.setattr(final_eval, "score", scored)
    with pytest.raises(cli.RefusedError, match="already scored"):
        final_eval.run(Path("data"), TEST, final_eval=True)


def test_the_cli_refuses_the_test_weeks_without_the_flag_and_scores_nothing(
    local_mlflow: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    _fake_run_inputs(monkeypatch)
    monkeypatch.setattr(final_eval, "score", pytest.fail)
    assert final_eval.main(["--split", "test"]) == cli.REFUSED


def test_the_cli_refuses_a_dirty_tree_for_the_test_weeks(
    local_mlflow: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    _fake_run_inputs(monkeypatch, code="abc123+dirty")
    monkeypatch.setattr(final_eval, "score", pytest.fail)
    assert final_eval.main(["--split", "test", "--final-eval"]) == cli.REFUSED


def test_the_cli_takes_no_training_split() -> None:
    with pytest.raises(SystemExit):
        final_eval.main(["--split", "train"])


def test_score_runs_one_pass_from_the_champions_alarms_to_labeled_incidents(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The real correlator and incident features on `fake_pipeline`'s storm and false alarm."""
    fake_pipeline(monkeypatch)
    passed: list[bool] = []

    def features_for(*_a: object, final_eval: bool = False, **_k: object) -> object:
        passed.append(final_eval)
        return SimpleNamespace(frame=pl.DataFrame(), reference=None, fault_schedule=SCHEDULE)

    monkeypatch.setattr(labels.offline, "features_for", features_for)
    monkeypatch.setattr(final_eval.tracking, "load_tuned", lambda _r: None)
    monkeypatch.setattr(final_eval.report, "gaps", lambda _f: pl.DataFrame())
    monkeypatch.setattr(
        final_eval.report, "score", lambda *_a, **_k: (_detection(detected=1), SCHEDULE)
    )
    scored = cr.Scored.of(labeled_incidents([]), labeler_output([]))
    monkeypatch.setattr(
        final_eval.classification_report,
        "scored",
        lambda *_a: cr.AllScored(scored, scored, scored, "v"),
    )
    models = final_eval.Models(SimpleNamespace(info=SimpleNamespace(run_id="r")), None, "v1")  # type: ignore[arg-type]
    s = final_eval.score(Path("data"), VALIDATION, models, final_eval=True)
    assert passed == [True]
    assert (s.correlation.incidents, s.correlation.false_incidents) == (2, 1)
    assert sorted(s.incidents[labels.LABEL]) == sorted([load_domain().no_fault(), "site_power"])
    assert s.detection.scoring.version == "7"
