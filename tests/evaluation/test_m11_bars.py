"""The Milestone 11 bars: delay from full effect per fault type, pooled mislabels."""

from __future__ import annotations

import dataclasses

from evaluation import labels, m11_bars
from evaluation.metrics import FaultOutcome
from producer.injector import Impact
from tests.evaluation.conftest import fault

PUSH = dataclasses.replace(fault("P", "config_push", ("CELL-3-1",), 10, 30), ramp=4)
OUTAGE = fault("O", "cell_outage", ("CELL-1-1",), 40, 45, impact=Impact.ISOLATED)
REROUTED = fault("R", "link_cut", ("CELL-2-1",), 50, 55, impact=Impact.NONE)


def _seen(f_id: str, f_type: str, time: int, *, detected: bool = True) -> FaultOutcome:
    return FaultOutcome(f_id, f_type, observable=True, detected=detected, time=time)


def test_full_effect_moves_a_ramped_fault_s_clock_and_no_other() -> None:
    assert m11_bars.from_full_effect(_seen("P", "config_push", 5), 4).time == 2
    assert m11_bars.from_full_effect(_seen("P", "config_push", 1), 4).time == 0  # in the ramp
    missed = _seen("P", "config_push", 19, detected=False)
    assert m11_bars.from_full_effect(missed, 4).time == 16  # the censoring time moves too
    assert m11_bars.from_full_effect(_seen("O", "cell_outage", 3), 1).time == 3


def test_delay_per_type_counts_impact_faults_only_with_onset_beside() -> None:
    outcomes = [
        _seen("P", "config_push", 5),
        _seen("O", "cell_outage", 0),
        _seen("R", "link_cut", 0),
    ]
    by_type = m11_bars.delay_by_type(outcomes, [PUSH, OUTAGE, REROUTED])
    assert set(by_type) == {"cell_outage", "config_push"}  # the no-impact link cut is apart
    push = by_type["config_push"]
    assert (push.onset.delay.value, push.full_effect.delay.value) == (5, 2)
    bars = {b.name: b for b in m11_bars.delay_bars(by_type)}
    assert bars["KM delay from full effect, config_push"].met
    assert "from onset 5" in bars["KM delay from full effect, config_push"].measured
    missed = m11_bars.delay_by_type([_seen("P", "config_push", 19, detected=False)], [PUSH])
    assert [b.met for b in m11_bars.delay_bars(missed)] == [False]  # never reached: not met
    assert m11_bars.delay_metrics(by_type) == {
        "m11.delay_full_effect.cell_outage": 0.0,
        "m11.delay_full_effect.config_push": 2.0,
    }


def test_wilson_interval_matches_the_textbook_value() -> None:
    lo, hi = m11_bars.wilson(10, 23)
    assert (round(lo, 3), round(hi, 3)) == (0.256, 0.632)
    assert m11_bars.wilson(0, 5)[0] == 0.0


def test_categories_under_ten_incidents_are_pooled_and_empty_ones_left_out() -> None:
    m = labels.Mislabels(
        labels.Rate(6, 30),
        {
            "site_power": labels.Rate(1, 12),
            "link_cut": labels.Rate(3, 5),
            "no_fault": labels.Rate(2, 13),
            "congestion": labels.Rate(0, 0),
        },
    )
    bars = m11_bars.mislabel_bars(m)
    assert [(b.name, b.met) for b in bars] == [
        ("Mislabels, site_power", True),
        ("Mislabels, no_fault", False),
        ("Mislabels, pooled (link_cut)", False),
    ]
    assert "95% CI" in bars[-1].measured
    assert m11_bars.mislabel_metrics(m) == {
        "m11.mislabels.pool.wrong": 3.0,
        "m11.mislabels.pool.total": 5.0,
    }


def test_no_pool_without_small_categories() -> None:
    m = labels.Mislabels(
        labels.Rate(0, 10), {"backhaul": labels.Rate(0, 10), "congestion": labels.Rate(0, 0)}
    )
    assert [b.name for b in m11_bars.mislabel_bars(m)] == ["Mislabels, backhaul"]
