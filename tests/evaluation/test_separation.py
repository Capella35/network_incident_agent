"""Separation of a fault type from normal rows (milestone 2, step 6d; milestone 12, step 2a), on
hand fixtures.

Local hour h of DAY starts at `t(6 * h)` (`conftest.t`); BUSY_HOURS 11-15 = t(66) .. t(95)."""

from __future__ import annotations

import dataclasses
import math
from datetime import date, timedelta
from pathlib import Path

import polars as pl
import pytest

from common import splits
from evaluation import ground_truth, separation
from producer.injector import Impact
from producer.topology import Index, Node
from streaming import features, offline
from tests.evaluation.conftest import DAY, SITE, fault, t

CFG = features.load_config()
LOAD = CFG.load_curve.load
LOAD_Z, NET_Z, SURPRISE = separation.signals(CFG)


def _load_rows(xs: list[float | None], at: int = 72) -> pl.DataFrame:
    """One cell, one row per day ending on DAY, at interval `at` (local 12:00), log1p load `xs`."""
    n = len(xs)
    return pl.DataFrame(
        {
            "cell_id": ["CELL-1-1"] * n,
            "interval_start": [t(at) - timedelta(days=n - 1 - i) for i in range(n)],
            "data_gap": [False] * n,
            LOAD: [None if x is None else math.expm1(x) for x in xs],
        }
    )


def test_load_surprise_is_z_against_the_same_hour_of_previous_days() -> None:
    out = separation.with_load_surprise(_load_rows([0.1, 0.2, 0.3, 0.5]), CFG)
    s = out[SURPRISE].to_list()
    assert s[:3] == [None, None, None]  # fewer than level.min_days (3) days of history
    assert s[3] == pytest.approx((0.5 - 0.2) / 0.1)  # mean 0.2, sample std 0.1 (> floor 0.05)


def test_load_surprise_counts_only_days_with_data_and_floors_the_std() -> None:
    gap = separation.with_load_surprise(_load_rows([0.1, None, 0.3, 0.5]), CFG)
    assert gap[SURPRISE][3] is None  # the null day is not a day of history
    flat = separation.with_load_surprise(_load_rows([0.2, 0.2, 0.2, 0.25]), CFG)
    assert flat[SURPRISE][3] == pytest.approx(0.05 / CFG.baseline.std_floor_log)
    big = separation.with_load_surprise(_load_rows([0.1, 0.2, 0.3, 50.0]), CFG)
    assert big[SURPRISE][3] == CFG.z_clip


def _frame(
    values: dict[tuple[str, int], float], gaps: frozenset[tuple[str, int]] = frozenset()
) -> pl.DataFrame:
    """Every interval of DAY on two cells; each signal = `values` at (cell, i), else 0."""
    keys = [(c, i) for c in ("CELL-1-1", "CELL-2-1") for i in range(144)]
    v = [values.get(k, 0.0) for k in keys]
    return pl.DataFrame(
        {
            "cell_id": [c for c, _ in keys],
            "site_id": [SITE[c] for c, _ in keys],
            "interval_start": [t(i) for _, i in keys],
            "data_gap": [k in gaps for k in keys],
            LOAD_Z: v,
            NET_Z: v,
            SURPRISE: v,
        }
    )


F_A = fault("A", "congestion", ("CELL-1-1",), 70, 74)  # widened: [69, 75)
F_B = fault("B", "cell_outage", ("CELL-2-1",), 80, 82)  # another type: still not "normal"


def test_fault_peaks_take_the_max_over_the_widened_window_on_its_cells() -> None:
    frame = _frame({("CELL-1-1", 69): 5.0, ("CELL-1-1", 75): 99.0, ("CELL-2-1", 72): 99.0})
    peaks = separation.fault_peaks(frame, [F_A], [LOAD_Z])
    assert peaks.rows() == [("A", 5.0)]  # 75 is past the window; CELL-2-1 is not its cell


def test_normal_busy_drops_fault_windows_gaps_and_quiet_hours() -> None:
    normal = separation.normal_rows(
        _frame({}, frozenset({("CELL-2-1", 66)})), [F_A, F_B], separation.BUSY_HOURS
    )
    got = set(zip(normal["cell_id"], normal["interval_start"], strict=True))
    busy = {(c, t(i)) for c in ("CELL-1-1", "CELL-2-1") for i in range(66, 96)}
    excluded = {("CELL-1-1", t(i)) for i in range(69, 75)} | {
        ("CELL-2-1", t(i)) for i in range(79, 83)
    }
    assert got == busy - excluded - {("CELL-2-1", t(66))}


def test_separates_compares_the_median_peak_with_the_normal_tail() -> None:
    normal = pl.Series(list(range(1001)), dtype=pl.Float64)  # p99.9 = 999
    assert separation.separates(pl.Series([1.0, 1000.0, 1000.0]), normal) == (1000.0, 999.0, True)
    assert separation.separates(pl.Series([1.0, 2.0, 1000.0]), normal)[2] is False
    assert separation.separates(pl.Series([None], dtype=pl.Float64), normal) == (None, 999.0, False)


def test_control_windows_shift_by_days_inside_the_span_and_avoid_faults() -> None:
    span = (t(0) - timedelta(days=1), t(0) + timedelta(days=2))  # DAY - 1 .. DAY + 1
    day = timedelta(days=1)
    later = ground_truth.Fault(
        "H",
        "backhaul",
        ("CELL-1-1",),
        t(70) + day,
        t(71) + day,
        "AGG-1",
        "AggregationNode",
        Impact.ISOLATED,
        None,
    )  # A +1d
    got = separation.control_windows([F_A], [F_A, later], span)
    assert [g.fault_id for g in got] == ["A@-1d"]
    assert (got[0].onset, got[0].end, got[0].cells) == (
        F_A.onset - timedelta(days=1),
        F_A.end - timedelta(days=1),
        F_A.cells,
    )


@pytest.mark.parametrize(("peak", "beat"), [(5.0, 0), (7.0, 1)])
def test_above_controls_needs_a_peak_above_every_own_control(peak: float, beat: int) -> None:
    peaks = pl.DataFrame({"fault_id": ["A", "B"], LOAD_Z: [peak, None]})
    control = pl.DataFrame({"fault_id": ["A@-1d", "A@+1d", "B@+1d"], LOAD_Z: [3.0, 6.0, 1.0]})
    odd = pl.DataFrame({"fault_id": ["x@y"], LOAD_Z: [peak]})  # an id with the separator in it
    odd_control = pl.DataFrame({"fault_id": ["x@y@+2d"], LOAD_Z: [6.0]})
    assert separation.above_controls(odd, odd_control, LOAD_Z) == (beat, 1)
    assert separation.above_controls(peaks, control, LOAD_Z) == (beat, 1)  # B has no peak


def test_run_reports_each_signal(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    frame = _frame({("CELL-1-1", 72): 9.0}).drop(SURPRISE)
    rows = _load_rows([0.1, 0.2, 0.3, 0.5])  # load surprise 3.0 at t(72), inside A's window
    monkeypatch.setattr(separation.data_prep, "require_processed_days", lambda *_a: {DAY: Path()})
    monkeypatch.setattr(
        separation.offline,
        "telemetry_with_history",
        lambda *_a, **_k: offline.WithHistory(rows, (), 2),
    )
    monkeypatch.setattr(separation.offline, "features_of", lambda *_a: frame)
    monkeypatch.setattr(separation.baseline, "load", lambda _d: None)
    monkeypatch.setattr(
        separation.ground_truth, "read", lambda *_a: ground_truth.GroundTruth((F_A, F_B), "fp")
    )
    md = separation.run(tmp_path, "congestion", separation.CHECKS["busy"])
    assert "1 congestion faults" in md
    assert "0 control windows" in md  # one day: no shifted window fits
    row = f"| {LOAD_Z} | 9.00 / 9.00 / 9.00 | 0.00 / 0.00 / 0.00 | 1 / 1 | n/a | 0 / 0 | yes |"
    assert row in md
    assert f"| A | 9.00 | 9.00 | {(0.5 - 0.2) / 0.1:.2f} |" in md


def test_a_change_is_how_much_worse_a_kpi_got_and_null_across_a_missing_row() -> None:
    bad = [f"{k.name}_bad" for k in features.feature_kpis(CFG)]
    at = [0, 1, 2, 3, 5, 6]  # interval 4 has no row
    frame = pl.DataFrame(
        {"cell_id": ["CELL-1-1"] * 6, "interval_start": [t(i) for i in at]}
        | {b: [0.0, 1.0, None, 4.0, 5.0, 9.0] for b in bad}
    )
    other = frame.with_columns(pl.lit("CELL-2-1").alias("cell_id"))
    out = separation.with_changes(pl.concat([frame, other]), CFG)
    three = out[f"{bad[0].removesuffix('_bad')}_change_3"].to_list()
    # rows three back: 3 -> 0; 5 and 6 are not three rows from 2 and 3; the next cell starts anew
    assert three == [None, None, None, 4.0, None, None] * 2


def test_the_trend_check_looks_only_before_full_effect() -> None:
    push = dataclasses.replace(F_A, ramp=3)  # onset 70: full effect at 72
    frame = _frame({("CELL-1-1", 69): 99.0, ("CELL-1-1", 71): 5.0, ("CELL-1-1", 72): 99.0})
    window = separation.CHECKS["trend"].window
    assert separation.fault_peaks(frame, [push], [LOAD_Z], window).rows() == [("A", 5.0)]
    assert separation.fault_peaks(frame, [F_A], [LOAD_Z], window).rows() == [("A", None)]  # ramp 1


def test_the_trend_check_reads_the_training_weeks(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    push = dataclasses.replace(F_A, fault_type="config_push", ramp=3)
    kpis = [k.name for k in features.feature_kpis(CFG)]
    worse = pl.col(LOAD_Z).alias  # every KPI got 7 worse at t(71), one interval after onset
    frame = _frame({("CELL-1-1", 71): 7.0}).with_columns(worse(f"{k}_bad") for k in kpis)
    asked = []

    def days(_dir: Path, split: splits.Split) -> dict[date, Path]:
        asked.append(split)
        return {DAY: Path()}

    def truth(_dir: Path, split: splits.Split) -> ground_truth.GroundTruth:
        asked.append(split)
        return ground_truth.GroundTruth((push,), "fp")

    monkeypatch.setattr(separation.data_prep, "require_processed_days", days)
    monkeypatch.setattr(separation.ground_truth, "read", truth)
    monkeypatch.setattr(
        separation.offline,
        "telemetry_with_history",
        lambda *_a, **_k: offline.WithHistory(pl.DataFrame(), (), 1),
    )
    monkeypatch.setattr(separation.offline, "features_of", lambda *_a: frame)
    monkeypatch.setattr(separation.baseline, "load", lambda _d: None)
    md = separation.run(tmp_path, "config_push", separation.CHECKS["trend"])
    assert asked == [splits.Split.TRAIN] * 2
    assert "vs normal rows (train" in md and "hours 0-23" in md
    row = f"| {kpis[0]}_change_3 | 7.00 / 7.00 / 7.00 | 0.00 / 0.00 / 0.00 | 1 / 1 "
    assert row in md


def test_neighbors_are_the_other_cells_of_the_site_and_the_other_sites_of_the_area() -> None:
    index = Index(
        [
            Node("CORE", "Core", None, 45.0, 9.0),
            *(Node(a, "AggregationNode", "CORE", 45.0, 9.0) for a in ("AGG-1", "AGG-2")),
            *(
                Node(s, "Site", a, 45.0, 9.0)
                for s, a in (("S1", "AGG-1"), ("S2", "AGG-1"), ("S3", "AGG-2"))
            ),
        ]
    )
    load = {"a": ("S1", 6.0), "b": ("S1", 2.0), "c": ("S1", None), "d": ("S2", 1.0)}
    load |= {"e": ("S2", 3.0), "f": ("S3", 50.0)}
    rows = pl.DataFrame(
        {
            "cell_id": list(load),
            "site_id": [s for s, _ in load.values()],
            "interval_start": [t(70)] * 6,
        }
        | {s: [x for _, x in load.values()] for s in (LOAD_Z, f"{LOAD_Z}_mean_3")}
    )
    later = rows.with_columns(pl.lit(t(71)).alias("interval_start"), pl.col(LOAD_Z) * 0)
    out = separation.with_neighbors(pl.concat([rows, later]), CFG, index).head(6)
    # a - b; b - a; c has no value; d and e against each other; f has no neighbor
    assert out[f"{LOAD_Z}_vs_site"].to_list() == [4.0, -4.0, None, -2.0, 2.0, None]
    # S1 against the mean of S2 (2.0), S2 against the mean of S1's two values (4.0); S3 is alone
    assert out[f"{LOAD_Z}_vs_area"].to_list() == [4.0, 0.0, None, -3.0, -1.0, None]


def test_main_rejects_an_unknown_fault_type(caplog: pytest.LogCaptureFixture) -> None:
    assert separation.main(["--fault-type", "no_such_fault"]) == 1
    assert "unknown fault type" in caplog.text
