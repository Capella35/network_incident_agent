from __future__ import annotations

from datetime import UTC, datetime

import numpy as np
import polars as pl
import pytest
from polars.testing import assert_frame_equal
from threadpoolctl import threadpool_info, threadpool_limits

from models import detectors as det
from streaming import features
from tests.models.conftest import OUTAGE, normal_rows, to_features

CFG = det.load_config()


@pytest.mark.parametrize("name", det.CANDIDATES)
def test_planted_outage_scores_above_normal(
    name: str, train: pl.DataFrame, normal_with_outage: pl.DataFrame
) -> None:
    scores = det.build(name, CFG).fit(train).score(normal_with_outage)["score"].to_list()
    after = OUTAGE.stop + max(features.load_config().windows)  # windows still hold the outage
    normal = scores[: OUTAGE.start] + scores[after:]
    assert max(scores[i] for i in OUTAGE) > max(normal)


@pytest.mark.parametrize("name", det.CANDIDATES)
def test_same_seed_same_scores(name: str, train: pl.DataFrame) -> None:
    a = det.build(name, CFG).fit(train).score(train)
    b = det.build(name, CFG).fit(train).score(train)
    assert_frame_equal(a, b)


@pytest.mark.parametrize("name", det.CANDIDATES)
def test_gap_rows_get_no_score(name: str, train: pl.DataFrame) -> None:
    frame = to_features(normal_rows(n_intervals=20, gaps=(5,)))
    scored = det.build(name, CFG).fit(train).score(frame)
    assert scored["score"][5] is None
    assert scored.row(5, named=True)[f"{det.CONTRIB}traffic_internet"] is None
    assert scored["score"].null_count() == 1
    assert scored.columns[: len(features.KEYS)] == list(features.KEYS)


def test_zscore_is_the_worst_oriented_kpi(normal_with_outage: pl.DataFrame) -> None:
    scored = det.build("zscore", CFG).score(normal_with_outage)
    oriented = normal_with_outage.select(
        pl.max_horizontal(
            features.oriented([k.name for k in features.feature_kpis(features.load_config())])
        )
    )
    assert scored["score"].to_list() == oriented.to_series().to_list()


def test_autoencoder_contributions_are_per_kpi(train: pl.DataFrame) -> None:
    scored = det.build("autoencoder", CFG).fit(train).score(train)
    contrib = [c for c in scored.columns if c.startswith(det.CONTRIB)]
    assert contrib == [det.CONTRIB + k.name for k in features.feature_kpis(features.load_config())]
    assert (scored.select(contrib).min_horizontal() >= 0).all()


def test_build_rejects_an_unknown_name() -> None:
    with pytest.raises(ValueError, match="unknown detector"):
        det.build("magic", CFG)


def _scored(rows: list[tuple[float, dict[str, float | None]]]) -> pl.DataFrame:
    t = datetime(2013, 12, 2, tzinfo=UTC)
    return pl.DataFrame(
        [
            {
                "cell_id": f"CELL-1-{i + 1}",
                "site_id": "SITE-1",
                "interval_start": t,
                "data_gap": False,
                "score": s,
                **{det.CONTRIB + k: v for k, v in c.items()},
            }
            for i, (s, c) in enumerate(rows)
        ]
    )


def test_alarms_carry_the_contributing_kpis() -> None:
    p = det.AlarmParams(kpi_share=0.5, max_kpis=2)
    scored = _scored(
        [
            (9.0, {"a": 9.0, "b": 5.0, "c": 4.0, "d": 1.0}),  # b >= 4.5; c too, but max_kpis 2
            (2.0, {"a": 2.0, "b": 0.0, "c": None, "d": 0.0}),  # below the threshold
            (6.0, {"a": -1.0, "b": -3.0, "c": None, "d": -2.0}),  # nothing positive: top only
        ]
    )
    out = det.alarms(scored, 5.0, p)
    assert out.columns == ["cell_id", "site_id", "interval_start", "score", "kpis"]
    assert out["cell_id"].to_list() == ["CELL-1-1", "CELL-1-3"]
    assert out["kpis"].to_list() == [["a", "b"], ["a"]]


def test_alarms_with_none_above_threshold() -> None:
    p = det.AlarmParams(kpi_share=0.5, max_kpis=2)
    assert det.alarms(_scored([(1.0, {"a": 1.0})]), 5.0, p).is_empty()


def test_non_finite_features_reach_models_as_neutral_zero() -> None:
    frame = pl.DataFrame({"a": [1.0, None, float("nan"), float("inf")]})
    assert det._matrix(frame, ["a"]).ravel().tolist() == [1.0, 0.0, 0.0, 0.0]


def test_training_rows_sample_once_then_stay_put(train: pl.DataFrame) -> None:
    once = det.training_rows(train, 500, seed=1)
    assert once.height == 500 and not once["data_gap"].any()
    assert_frame_equal(det.training_rows(once, 500, seed=1), once)  # fit can resample: no-op


OPENBLAS = any(i.get("internal_api") == "openblas" for i in threadpool_info())


@pytest.mark.skipif(
    not OPENBLAS,
    reason="numpy's BLAS here is not OpenBLAS (macOS: Accelerate, not shape-stable); the "
    "detector image and CI use OpenBLAS",
)
def test_autoencoder_scores_a_row_the_same_in_any_batch(train: pl.DataFrame) -> None:
    """The Spark job scores what each micro-batch releases (often a few rows per cell); a row's
    score must not depend on that (`SCORE_BLOCK`). One BLAS thread, as in the detector image."""
    model = det.build("autoencoder", CFG).fit(train)
    rows = train.head(300)
    with threadpool_limits(limits=1):
        whole = model.score(rows)
        sizes = [1, 2, 3, 5, 8, 13, 21, 39, 129, 79]  # incl. one over a block, odd
        starts = [sum(sizes[:i]) for i in range(len(sizes))]
        parts = pl.concat(model.score(rows.slice(s, k)) for s, k in zip(starts, sizes, strict=True))
    assert parts.height == whole.height
    assert_frame_equal(parts, whole, check_exact=True)


class Planted(det.Detector):
    """Scores given row by row (None: no score), all on one KPI: what a union member returns."""

    name = "planted"

    def __init__(self, scores: list[float | None], kpi: str) -> None:
        super().__init__(0, det.ZScoreParams())
        self.scores, self.kpi = scores, kpi

    def fit(self, train: pl.DataFrame) -> Planted:
        return self

    def _score(self, frame: pl.DataFrame) -> tuple[np.ndarray, pl.DataFrame]:
        s = pl.Series(self.scores, dtype=pl.Float64)
        return s.to_numpy(), pl.DataFrame({k: s if k == self.kpi else s * 0 for k in self.kpis})


def _frame(n: int) -> pl.DataFrame:
    return to_features(normal_rows(n_intervals=n))


def test_union_scores_each_row_by_the_member_furthest_above_its_threshold() -> None:
    a = Planted([0.8, 0.9, None], "latency_ms")  # threshold 0.7
    b = Planted([None, 60.0, 40.0], "traffic_sms")  # threshold 30
    tuned = det.Union([(a, 0.7), (b, 30.0)])
    out = det.alarms(tuned.score(_frame(3)), 1.0, CFG.alarm)
    assert out["score"].to_list() == pytest.approx([0.8 / 0.7, 2.0, 40 / 30])
    assert out["kpis"].to_list() == [["latency_ms"], ["traffic_sms"], ["traffic_sms"]]
    assert tuned.params()["members"] == ("planted", "planted")


def test_union_tie_goes_to_the_earlier_member_and_no_member_means_no_score() -> None:
    a = Planted([2.0, None], "latency_ms")
    b = Planted([4.0, None], "traffic_sms")
    scored = det.Union([(a, 1.0), (b, 2.0)]).score(_frame(2))
    assert scored["score"].to_list() == [2.0, None]
    assert scored[f"{det.CONTRIB}latency_ms"][0] == 2.0
    assert scored[f"{det.CONTRIB}traffic_sms"][0] == 0.0


@pytest.mark.parametrize("thresholds", [(1.0,), (1.0, 0.0)])
def test_union_refuses_one_member_or_a_threshold_at_or_below_zero(
    thresholds: tuple[float, ...],
) -> None:
    with pytest.raises(ValueError, match="threshold > 0"):
        det.Union([(Planted([1.0], "latency_ms"), t) for t in thresholds])


@pytest.mark.parametrize("name", CFG.members)
def test_a_rule_member_scores_its_feature_and_names_only_its_kpi(
    name: str, normal_with_outage: pl.DataFrame
) -> None:
    member = det.rule(name, CFG)
    p = CFG.members[name]
    scored = member.fit(normal_with_outage).score(normal_with_outage)
    assert member.name == name
    assert scored["score"].to_list() == normal_with_outage[p.feature].to_list()
    (hit,) = det.alarms(scored.head(1), -1e9, CFG.alarm)["kpis"].to_list()
    assert hit == [p.kpi]


@pytest.mark.parametrize("change", [{"kpi": "no_such_kpi"}, {"feature": "latency_ms_z_mean_999"}])
def test_a_rule_member_refuses_a_feature_that_does_not_exist(change: dict[str, object]) -> None:
    p = CFG.members["latency"].model_copy(update=change)
    with pytest.raises(ValueError, match="no feature"):
        det.Rule("latency", CFG.seed, p)
