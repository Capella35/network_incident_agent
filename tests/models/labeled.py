"""Hand-written labeled incidents for a whole `make classify` run, shared by its tests and the
classification report's (milestone 4): the labeling and the data snapshot are faked."""

from __future__ import annotations

import polars as pl
import pytest

from classification import columns as col
from common import splits
from common.domain import load_domain
from evaluation import labels
from models import classify
from tests.classification.conftest import TRAIN_TYPES, frame, row, training

NOTHING = load_domain().no_fault()


def validation_frame(*, baseline_right: bool) -> pl.DataFrame:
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
