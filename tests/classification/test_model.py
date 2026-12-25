"""`classification.model`: the XGBoost category, the "nothing wrong" rule, severity and team by
the domain rule, the constraint check, the signature-only baseline, the pyfunc form (milestone 4,
step 4). Hand-written feature rows (`tests/classification/conftest.py`)."""

from __future__ import annotations

from dataclasses import replace

import polars as pl
import pytest

from classification import columns as col
from classification import model
from common.domain import load_domain
from tests.classification.conftest import PARAMS, TRAIN_TYPES, fitted, frame, row, training

NOTHING = load_domain().no_fault()


def test_each_trained_fault_type_is_labeled_with_its_rule_fields() -> None:
    out = fitted().predict(frame([row(f"I-{f}", f) for f in TRAIN_TYPES]))
    assert out.schema == model.OUTPUT
    assert out[col.CATEGORY].to_list() == list(TRAIN_TYPES)
    assert out[col.SEVERITY].to_list() == ["minor", "major", "critical", "major"]
    assert out[col.TEAM].to_list() == ["ran", "field_ops", "transport", "core_config"]
    assert out[col.VIOLATIONS].to_list() == [[], [], [], []]
    assert all(0.5 < c <= 1.0 for c in out[col.CONFIDENCE])


def test_every_real_type_is_a_class_even_without_a_training_example() -> None:
    clf = fitted()
    assert clf.categories == load_domain().real_faults()  # congestion included
    assert clf.booster.num_features() == len(col.columns()) + len(clf.vectorizer.vocabulary_)


def test_no_signature_match_is_labeled_nothing_wrong_by_the_rule() -> None:
    weak = row("I-1", "site_power", **{col.match_column("site_power"): 0.3})
    out = fitted().predict(frame([weak])).row(0, named=True)
    assert out[col.CATEGORY] == NOTHING
    assert out[col.CONFIDENCE] == pytest.approx(0.7)
    assert (out[col.SEVERITY], out[col.TEAM], out[col.VIOLATIONS]) == (None, None, [])
    # off at 0: even an incident no signature matches gets a real type
    nothing_fits = row("I-3", "site_power", **{col.match_column("site_power"): 0.0})
    off = fitted(replace(PARAMS, no_fault_below=0.0)).predict(frame([nothing_fits]))
    assert off[col.CATEGORY].to_list() != [NOTHING]
    # at the threshold the rule stands back and XGBoost picks a real type
    edge = row("I-2", "site_power", **{col.match_column("site_power"): 0.5})
    assert fitted().predict(frame([edge]))[col.CATEGORY].to_list() != [NOTHING]


def test_rule_fields_and_violations_follow_the_category_and_root() -> None:
    levels = ["Cell", "Site", "AggregationNode", "Site"]  # the last: no change event seen
    rows = frame([row(f"I-{i}", **{col.ROOT_LEVEL: lv}) for i, lv in enumerate(levels)])
    out = model.label_rows(rows, ["congestion"] * 3 + ["config_push"], [None] * 4)
    assert out[col.SEVERITY].to_list() == ["minor", "major", None, "major"]
    assert out[col.TEAM].to_list() == ["ran_capacity"] * 3 + ["core_config"]
    assert out[col.VIOLATIONS].to_list() == [
        [],
        [],
        ["congestion is not rooted at a AggregationNode"],
        ["config_push without a change event on an affected site before onset"],
    ]


def test_the_nothing_wrong_label_breaks_no_constraint() -> None:
    nothing = load_domain().fault(NOTHING)
    assert model.violations(nothing, "AggregationNode", has_change=False) == []


def test_signature_baseline_takes_the_top_candidates_signature() -> None:
    out = model.signature_baseline(frame([row("a", "backhaul"), row("b")]))
    assert out[col.CATEGORY].to_list() == ["backhaul", NOTHING]
    assert out[col.CONFIDENCE].to_list() == [None, None]


def test_fit_needs_a_real_fault_and_skips_nothing_wrong_rows() -> None:
    with pytest.raises(ValueError, match="real fault type"):
        model.Classifier.fit(frame([row("x")]), [NOTHING], PARAMS, seed=7)
    x, y = training(per_type=3)
    x = pl.concat([x, frame([row("false-1")])])
    clf = model.Classifier.fit(x, [*y, NOTHING], PARAMS, seed=7)  # the rule's label: left out
    assert clf.predict(frame([row("I", "backhaul")]))[col.CATEGORY].to_list() == ["backhaul"]


def test_report_text_is_optional_and_unseen_words_are_ignored() -> None:
    assert fitted(replace(PARAMS, max_tfidf_terms=0)).vectorizer is None
    x, y = training(per_type=3)
    no_text = x.with_columns(pl.lit("").alias(col.REPORT_TEXT))
    assert model.Classifier.fit(no_text, y, PARAMS, seed=7).vectorizer is None  # no vocabulary
    unseen = row("I", "site_power", **{col.REPORT_TEXT: "zebra quartz"})
    assert fitted().predict(frame([unseen]))[col.CATEGORY].to_list() == ["site_power"]


def test_a_fit_is_deterministic_and_the_pyfunc_form_labels_the_same() -> None:
    rows = frame([row(f"I-{f}", f) for f in TRAIN_TYPES])
    first, again = fitted().predict(rows), fitted().predict(rows)
    assert first.equals(again)
    via_pyfunc = model.ClassifierModel(fitted()).predict(None, rows.to_pandas())
    assert pl.from_pandas(via_pyfunc).equals(first)


def test_no_incidents_give_an_empty_frame() -> None:
    assert fitted().predict(frame([])).schema == model.OUTPUT


def test_a_change_without_a_clean_decline_still_meets_the_config_push_constraint() -> None:
    """Noise can break the signature's decline (no `minutes_since_change`), but the change is in
    the log: the label is not flagged for a missing change event."""
    noisy = row("I", **{col.ROOT_LEVEL: "Site", col.CHANGE_SEEN: 1.0})
    out = model.label_rows(frame([noisy]), ["config_push"], [None])
    assert out[col.VIOLATIONS].to_list() == [[]]


def test_a_label_breaking_a_constraint_falls_back_to_the_signature_label() -> None:
    rows = frame([row("ok", "backhaul"), row("broken", "site_power"), row("none")])
    classified = model.label_rows(rows, ["backhaul", "config_push", "cell_outage"], [0.9] * 3)
    out = model.constraint_fallback(classified, model.signature_baseline(rows))
    assert out.schema == model.LABELED
    assert out[col.CATEGORY].to_list() == ["backhaul", "site_power", "cell_outage"]
    assert out[col.LABEL_SOURCE].to_list() == [
        col.FROM_CLASSIFIER,
        col.FROM_SIGNATURE,  # config_push with no change event seen
        col.FROM_CLASSIFIER,
    ]
    assert out[col.CONFIDENCE].to_list() == [0.9, None, 0.9]  # the baseline has none
    assert out[col.VIOLATIONS].to_list() == [[], [], []]


def test_the_fallback_needs_the_same_incidents_in_the_same_order() -> None:
    rows = frame([row("a", "backhaul"), row("b", "backhaul")])
    baseline = model.signature_baseline(rows)
    with pytest.raises(ValueError, match="same incidents"):
        model.constraint_fallback(baseline.reverse(), baseline)
    empty = model.signature_baseline(frame([]))
    assert model.constraint_fallback(empty, empty).schema == model.LABELED
