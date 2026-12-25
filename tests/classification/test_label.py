"""`classification.label`: a label's stored row form (milestone 4, step 5) and the constraint
fallback (milestone 11). Labeling itself is tested through the streaming correlator
(`tests/correlation/test_service.py`)."""

from __future__ import annotations

from typing import cast

import polars as pl

from classification import columns as col
from classification import model
from classification.label import UNLABELED, Label, Labeler, label
from tests.correlation.conftest import alarms, correlated, each, inputs


def test_a_label_round_trips_through_its_stored_row() -> None:
    label = Label(
        "site_power", "major", "field_ops", 0.875, ("a note",), "classifier/4", "classifier"
    )
    row = label.row()
    assert len(row) == len(Label.STORED) == len(UNLABELED)
    assert Label.of_row(row) == label
    assert Label.of_row(UNLABELED) is None


class _AlwaysConfigPush:
    """A classifier stand-in that labels every incident a config push (with no change event in
    these fixtures, a broken constraint)."""

    def predict(self, frame: pl.DataFrame) -> pl.DataFrame:
        return model.label_rows(frame, ["config_push"] * frame.height, [0.9] * frame.height)


def test_a_label_breaking_a_constraint_is_stored_as_the_signature_label() -> None:
    cells = ["CELL-1-1", "CELL-1-2"]
    overrides = each(cells, range(2), traffic_ratio=0.0)  # SITE-1 dark: site_power matches
    c = correlated(alarms(cells, range(2)), overrides)
    labeler = Labeler(cast(model.Classifier, _AlwaysConfigPush()), "classifier/9")
    (labeled,) = label([(c, inputs(overrides))], [], labeler)
    assert labeled.label is not None
    assert (labeled.label.category, labeled.label.source) == ("site_power", col.FROM_SIGNATURE)
    assert (labeled.label.confidence, labeled.label.violations) == (None, ())
