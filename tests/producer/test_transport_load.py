"""MODELED transport capacity and congestion (milestone 10 step 3b) on `small_index`: SITE-1,
SITE-2 (backup LNK-4 to AGG-2) under AGG-1; SITE-3 under AGG-2; ring LNK-5; core uplinks
LNK-6 (AGG-1) and LNK-7 (AGG-2)."""

from __future__ import annotations

import json
from datetime import UTC, datetime
from pathlib import Path

import polars as pl
import pytest

from common import splits
from producer import integrity, kpi_model, topology, transport_load
from tests.producer.conftest import flat_loads, small_index
from tests.producer.test_kpi_model import traffic

INDEX = small_index()
TRAIN_DAY = splits.days(splits.Split.TRAIN)[0]
AT = datetime(2013, 12, 2, 8, 0, tzinfo=UTC)  # flat_loads has the same load at every interval


def _frame() -> pl.DataFrame:
    """Every cell (squares 1..9) at internet 1.0 for 4 intervals: a site's load is 3.0."""
    return traffic(TRAIN_DAY, {sq: [1.0] * 4 for sq in range(1, 10)})


def test_capacity_is_the_no_fault_load_quantile_times_headroom() -> None:
    params = kpi_model.load_params()
    cap = transport_load.calibrate([TRAIN_DAY], _frame(), INDEX, params)["capacity"]
    h = params.capacity.headroom
    site = 3.0  # three cells at 1.0
    assert cap["LNK-1"] == pytest.approx(site * h)  # SITE-1's main uplink
    assert cap["LNK-6"] == cap["AGG-1"] == pytest.approx(2 * site * h)  # SITE-1 + SITE-2
    assert cap["LNK-7"] == pytest.approx(site * h)  # SITE-3
    assert cap["LNK-4"] == cap["LNK-2"]  # a backup uplink is sized like its site's main one
    # the only ring link stands by with no ring link carrying traffic to copy: the floor
    median = sorted([site] * 4 + [2 * site] * 2 + [site] * 2 + [0.0])[4]
    assert cap["LNK-5"] == pytest.approx(median * params.capacity.min_fraction_of_median * h)


def test_a_standby_ring_link_is_sized_like_the_ring_links_carrying_traffic() -> None:
    q = {"LNK-A": 10.0, "LNK-B": 30.0, "LNK-C": 0.0, "LNK-D": 0.5}
    transport_load._size_standby_rings(q, ["LNK-A", "LNK-B", "LNK-C", "LNK-D"], floor=1.0)
    assert q == {"LNK-A": 10.0, "LNK-B": 30.0, "LNK-C": 20.0, "LNK-D": 20.0}


def test_calibration_leaves_out_data_gaps_and_needs_training_days() -> None:
    params = kpi_model.load_params()
    # a gap interval with a huge value elsewhere would raise the quantile if it were counted
    frame = traffic(TRAIN_DAY, {sq: [1.0, 1.0, 1.0, 50.0] for sq in range(1, 10)}, gaps={(1, 3)})
    cap = transport_load.calibrate([TRAIN_DAY], frame, INDEX, params)["capacity"]
    assert cap["LNK-1"] == pytest.approx(3.0 * params.capacity.headroom)
    with pytest.raises(ValueError, match="no training days"):
        transport_load.calibrate([], frame, INDEX, params)
    with pytest.raises(ValueError, match="only train days"):
        transport_load.calibrate(splits.days(splits.Split.VALIDATION)[:1], frame, INDEX, params)


def test_nothing_congests_without_a_failure() -> None:
    tight = flat_loads(**{"LNK-7": 12.5})  # SITE-3 alone: utilisation 0.8, the onset
    assert transport_load.congestion(INDEX, frozenset(), tight, AT) == {}


def test_a_cut_uplink_congests_every_site_on_the_surviving_one() -> None:
    tight = flat_loads(**{"LNK-7": 12.5})
    got = transport_load.congestion(INDEX, frozenset({"LNK-6"}), tight, AT)
    assert set(got) == {"SITE-1", "SITE-2", "SITE-3"}
    traffic_mult, latency_mult = got["SITE-3"]
    assert traffic_mult == pytest.approx(12.5 / 30)  # rho 2.4: carries 1 / rho
    # queueing at the 0.98 cap against SITE-3's normal rho 0.8 (the onset: no slowdown)
    assert latency_mult == pytest.approx((1 - 0.8) / (1 - 0.98))


def test_congestion_is_relative_to_the_no_fault_state() -> None:
    # LNK-7 already at rho 2.0 with SITE-3 alone: the same rho under the fault adds nothing
    loads = flat_loads(**{"LNK-7": 5.0, "LNK-6": 1e9})
    got = transport_load.congestion(INDEX, frozenset({"LNK-4"}), loads, AT)
    assert "SITE-3" not in got  # a backup cut changes nobody's route or load
    # an isolated site is not in the result (it is the injector's: traffic lost)
    cut_off = transport_load.congestion(INDEX, frozenset({"LNK-1"}), flat_loads(), AT)
    assert "SITE-1" not in cut_off


def test_load_reads_the_whole_split_and_refuses_the_test_weeks(tmp_path: Path) -> None:
    with pytest.raises(ValueError, match="final numbers"):
        transport_load.load(tmp_path, splits.Split.TEST, INDEX, onset=0.8)
    with pytest.raises(FileNotFoundError, match="make calibrate-transport"):
        transport_load.load(tmp_path, splits.Split.VALIDATION, INDEX, onset=0.8)
    processed = tmp_path / "processed"
    processed.mkdir()
    (processed / topology.LINKS_FILE).write_text("link_id\n")
    calib = processed / transport_load.CALIBRATION_FILE
    calib.write_text(json.dumps({"capacity": {}, "topology_links_sha256": "0" * 64}))
    with pytest.raises(ValueError, match="calibrated on other links"):
        transport_load.load(tmp_path, splits.Split.VALIDATION, INDEX, onset=0.8)
    links = integrity.sha256_file(processed / topology.LINKS_FILE)
    calib.write_text(json.dumps({"capacity": {}, "topology_links_sha256": links}))
    with pytest.raises(FileNotFoundError, match="not processed"):
        transport_load.load(tmp_path, splits.Split.VALIDATION, INDEX, onset=0.8)


def test_element_loads_skip_the_site_and_the_core() -> None:
    routes: dict[str, topology.Route | None] = {
        "SITE-1": INDEX.route("SITE-1"),
        "SITE-2": None,  # isolated: carries nothing
    }
    assert transport_load.element_loads(routes, {"SITE-1": 4.0, "SITE-2": 9.0}) == {
        "LNK-1": 4.0,
        "AGG-1": 4.0,
        "LNK-6": 4.0,
    }


def test_cli_reports_missing_inputs(tmp_path: Path) -> None:
    assert transport_load.main(["--data-dir", str(tmp_path)]) == 1
