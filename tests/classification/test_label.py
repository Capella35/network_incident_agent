"""`classification.label`: a label's stored row form (milestone 4, step 5). Labeling itself is
tested through the streaming correlator (`tests/correlation/test_service.py`)."""

from __future__ import annotations

from classification.label import UNLABELED, Label


def test_a_label_round_trips_through_its_stored_row() -> None:
    label = Label("site_power", "major", "field_ops", 0.875, ("a note",), "classifier/4")
    row = label.row()
    assert len(row) == len(Label.STORED) == len(UNLABELED)
    assert Label.of_row(row) == label
    assert Label.of_row(UNLABELED) is None
