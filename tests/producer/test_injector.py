from __future__ import annotations

import json
from dataclasses import replace
from datetime import UTC, datetime
from pathlib import Path

import polars as pl
import pytest

from common import splits
from common.changes import ChangeEvent
from common.domain import load_domain
from common.power import PowerEvent, PowerKind
from producer import grid, kpi_model, milan, replay, reports, topology
from producer import injector as inj
from tests.factories import SOURCES
from tests.producer.conftest import cell_loads, flat_loads, small_index, write_grid
from tests.producer.conftest import node as _node
from tests.producer.test_kpi_model import traffic

VAL = splits.Split.VALIDATION
DAY = splits.days(VAL)[0]
T0 = datetime.combine(DAY, datetime.min.time(), UTC)  # traffic() starts at UTC midnight


def _at(i: int) -> datetime:
    return T0 + i * inj.INTERVAL


@pytest.fixture
def cfg() -> inj.Config:
    return inj.load_config()


CELL_SQUARES = {f"CELL-{s}-{k}": 3 * (s - 1) + k for s in (1, 2, 3) for k in (1, 2, 3)}
INDEX = small_index()
CFG = inj.load_config()
FLAT = flat_loads()  # no element ever congested

# SITE-1 loses power for 3 intervals from interval 10 (variants via dataclasses.replace)
SITE_POWER = inj.InjectedFault(
    fault_id="f-0",
    fault_type="site_power",
    root_node="SITE-1",
    root_level="Site",
    cells=("CELL-1-1", "CELL-1-2", "CELL-1-3"),
    onset=_at(10),
    duration=3,
    severity="major",
    traffic_factor=0.0,
    latency_factor=1.0,
    ramp=1,
    impact=inj.Impact.ISOLATED,
    noticed_cells=("CELL-1-1", "CELL-1-2", "CELL-1-3"),
)


# --- config and topology ---------------------------------------------------------------------


def test_config_covers_exactly_the_real_fault_types(cfg: inj.Config) -> None:
    assert set(cfg.types) == {f.name for f in load_domain().faults.values() if f.is_real}
    assert set(cfg.seeds) == set(splits.Split)


def test_the_holdout_swaps_only_the_validation_seed_and_only_inside_its_block() -> None:
    tuning = inj.load_config()
    with inj.holdout():
        held = inj.load_config()
        assert inj.holdout_selected()
        with inj.holdout(False):  # what models were gated on, from inside the hold-out
            assert inj.load_config().seeds == tuning.seeds
    assert not inj.holdout_selected() and inj.load_config().seeds == tuning.seeds
    assert held.seeds == {**tuning.seeds, VAL: tuning.holdout_seed}
    path = inj.ground_truth_path(Path("p"), VAL, held)
    assert path.name == f"validation-{tuning.holdout_seed}.parquet"  # never over the tuning one


def test_a_validation_seed_swaps_only_the_validation_seed_and_expects_no_file(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    tuning = inj.load_config()
    with inj.validation_seed(900001), inj.holdout():  # the explicit seed wins
        cfg = inj.load_config()
        inj.check_schedule(tmp_path, VAL, cfg, "any")
    assert cfg.seeds == {**tuning.seeds, VAL: 900001}
    assert inj.load_config().seeds == tuning.seeds
    assert not caplog.records  # no warning about a missing ground-truth file


@pytest.mark.parametrize("seed", [CFG.holdout_seed, *CFG.seeds.values()])
def test_a_validation_seed_is_never_a_schedule_with_a_file(seed: int) -> None:
    with pytest.raises(ValueError, match="one of injector_config"), inj.validation_seed(seed):
        pass


def test_the_holdout_is_a_validation_schedule_only(caplog: pytest.LogCaptureFixture) -> None:
    assert inj.main(["--split", "train", "--holdout"]) == 1
    assert "--split validation" in caplog.text


@pytest.mark.parametrize(
    ("old", "new"),
    [
        ("holdout_seed: 20131214", "holdout_seed: 20131213"),  # a split's seed
        ("duration: [3, 36]", "duration: [36, 3]"),  # low > high
        ("ramp: [3, 6]", "ramp: [0, 6]"),  # ramp below 1
        ("  backhaul:", "  fibre_cut:"),  # not a real fault type
        ("dying_gasp: 0.8", "dying_gasp: 0.0"),  # a power_loss type that never gasps
        ("peak: [1.1, 1.8]", "peak: [0.9, 1.8]"),  # an overload under the capacity
        ("intervals: [3, 24]          #", "intervals: [0, 24]  #"),  # a battery that never lasts
        ("min_intervals: 3", "min_intervals: 4"),  # longer than the shortest congestion fault
    ],
)
def test_config_rejects_bad_values(tmp_path: Path, old: str, new: str) -> None:
    text = Path(inj.__file__).with_name("injector_config.yaml").read_text()
    assert old in text
    (tmp_path / "c.yaml").write_text(text.replace(old, new, 1))
    with pytest.raises(ValueError):
        inj.load_config(tmp_path / "c.yaml")


def test_cells_under_follow_the_topology(index: topology.Index) -> None:
    assert index.cells_under("CELL-2-2") == ("CELL-2-2",)
    assert index.cells_under("SITE-3") == ("CELL-3-1", "CELL-3-2", "CELL-3-3")
    assert len(index.cells_under("AGG-1")) == 6
    assert len(index.cells_under("CORE-1")) == 9


def test_index_loads_a_generated_topology(tmp_path: Path) -> None:
    """The real generator's output, not a hand-made CSV: catches a column change."""
    write_grid(tmp_path / "grid.geojson")
    squares = grid.load_squares(tmp_path / "grid.geojson")
    subset = grid.select_block(
        squares, grid.nearest_square(squares, *grid.DUOMO_LON_LAT), grid.SUBSET_BLOCK
    )
    topology.write(topology.build(squares, subset, topology.load_config()), tmp_path, {})
    index = topology.load_index(tmp_path)
    assert len(index.cells_by_square()) == 144 and len(index.cell_sites()) == 144
    assert len(index.cells_under(index.of_type("Core")[0])) == 144
    assert all(len(index.cells_under(s)) == 3 for s in index.of_type(index.site_type))


# --- schedule --------------------------------------------------------------------------------


def test_schedule_is_deterministic_and_seed_dependent(
    index: topology.Index, cfg: inj.Config
) -> None:
    a, b = inj.schedule(VAL, index, cfg, loads=FLAT), inj.schedule(VAL, index, cfg, loads=FLAT)
    assert a == b and a and inj.fingerprint(a) == inj.fingerprint(b)
    other = cfg.model_copy(update={"seeds": {**cfg.seeds, VAL: cfg.seeds[VAL] + 1}})
    assert inj.fingerprint(inj.schedule(VAL, index, other, loads=FLAT)) != inj.fingerprint(a)


def test_schedule_respects_domain_config_and_calendar(
    index: topology.Index, cfg: inj.Config
) -> None:
    domain = load_domain()
    split_slots = {t for d in splits.days(VAL) for t in milan.day_intervals(d)}
    faults = inj.schedule(VAL, index, cfg, loads=FLAT)
    for f in faults:
        spec, params = domain.fault(f.fault_type), cfg.types[f.fault_type]
        assert f.root_level in spec.root_levels and f.severity in spec.severities
        if params.transport:
            failed = frozenset({f.root_node} | ({f.second_root} if f.second_root else set()))
            assert f.isolated_sites == index.isolated_by(failed)
            assert f.rerouted_sites == index.rerouted_by(failed)
        else:
            assert f.cells == index.cells_under(f.root_node) and f.second_root is None
        assert params.duration[0] <= f.duration <= params.duration[1]
        assert params.traffic_factor[0] <= f.traffic_factor <= params.traffic_factor[1]
        assert params.latency_factor[0] <= f.latency_factor <= params.latency_factor[1]
        assert params.ramp[0] <= f.ramp <= params.ramp[1]
        assert f.onset in split_slots and f.end - inj.INTERVAL in split_slots
        assert (f.change_id is not None) == spec.needs_change_event
    for i, f in enumerate(faults):
        assert not any(f.overlaps(g) for g in faults[i + 1 :])


def test_test_split_only_for_the_final_evaluation(index: topology.Index, cfg: inj.Config) -> None:
    with pytest.raises(inj.InjectorError, match="final numbers"):
        inj.schedule(splits.Split.TEST, index, cfg, loads=FLAT)
    assert inj.schedule(splits.Split.TEST, index, cfg, loads=FLAT, final_eval=True)


def test_change_events_precede_config_pushes_and_include_decoys(
    index: topology.Index, cfg: inj.Config
) -> None:
    faults = inj.schedule(VAL, index, cfg, loads=FLAT)
    events = inj.change_events(faults, index, cfg, VAL)
    pattern = load_domain().entity("ChangeEvent")
    assert all(pattern.matches(e.change_id) for e in events)
    assert len({e.change_id for e in events}) == len(events)
    by_id = {e.change_id: e for e in events}
    lo, hi = cfg.change_lead_intervals
    pushes = [f for f in faults if f.change_id is not None]
    for f in pushes:
        e = by_id[str(f.change_id)]
        assert e.site_id == f.root_node
        assert lo * inj.INTERVAL <= f.onset - e.applied_at <= hi * inj.INTERVAL
    assert len(events) == len(pushes) + len(faults) * cfg.decoy_changes_per_fault


def _gasping(cfg: inj.Config, p: float) -> inj.Config:
    """`cfg` with every gasping type's probability set to `p` and no false gasps."""
    types = {
        n: tp.model_copy(update={"dying_gasp": p}) if tp.dying_gasp else tp
        for n, tp in cfg.types.items()
    }
    return cfg.model_copy(update={"types": types, "false_gasps_per_fault": 0})


def test_power_events_are_the_configured_gasps_plus_false_ones(
    index: topology.Index, cfg: inj.Config
) -> None:
    faults = inj.schedule(VAL, index, cfg, loads=FLAT)
    gasping = {n for n, tp in cfg.types.items() if tp.dying_gasp}
    failed = [f for f in faults if f.fault_type in gasping]
    assert failed, "the small schedule needs a fault of a gasping type"
    every = inj.dying_gasps(faults, index, _gasping(cfg, 1.0), VAL)
    assert sorted((e.site_id, e.sent_at) for e in every) == sorted(
        (f.root_node, f.onset) for f in failed
    )
    assert inj.dying_gasps(faults, index, _gasping(cfg, 0.0), VAL) == []
    events = inj.dying_gasps(faults, index, cfg, VAL)
    pattern = load_domain().entity("PowerEvent")
    assert all(pattern.matches(e.event_id) for e in events)
    assert len({e.event_id for e in events}) == len(events)
    no_false = cfg.model_copy(update={"false_gasps_per_fault": 0})
    real = {(e.site_id, e.sent_at) for e in inj.dying_gasps(faults, index, no_false, VAL)}
    assert real <= {(e.site_id, e.sent_at) for e in events}  # false ones drawn after the real
    assert len(events) == len(real) + len(faults) * cfg.false_gasps_per_fault
    assert events == inj.dying_gasps(faults, index, cfg, VAL)  # seeded: the same every time


def test_gasps_never_shift_the_schedule(index: topology.Index, cfg: inj.Config) -> None:
    quiet = _gasping(cfg, 0.0)
    assert inj.schedule(VAL, index, quiet, loads=FLAT) == inj.schedule(VAL, index, cfg, loads=FLAT)


def test_a_gasp_from_a_type_not_rooted_at_a_site_is_refused(
    index: topology.Index, cfg: inj.Config
) -> None:
    faults = inj.schedule(VAL, index, cfg, loads=FLAT)
    other = next(f for f in faults if f.root_level != index.site_type)
    types = {
        **cfg.types,
        other.fault_type: cfg.types[other.fault_type].model_copy(update={"dying_gasp": 0.5}),
    }
    with pytest.raises(inj.InjectorError, match="dying gasp"):
        inj.dying_gasps(faults, index, cfg.model_copy(update={"types": types}), VAL)


def test_for_days_keeps_exactly_the_faults_touching_the_days(
    index: topology.Index, cfg: inj.Config
) -> None:
    days = splits.days(VAL)[2:4]
    report_cfg = reports.load_config()
    got = inj.for_days(VAL, days, index, cfg, loads=FLAT, report_cfg=report_cfg)
    whole = inj.schedule(VAL, index, cfg, loads=FLAT)
    start, end = milan.day_intervals(days[0])[0], milan.day_intervals(days[-1])[-1]
    assert got.faults and got.fingerprint == inj.fingerprint(whole)
    for f in whole:  # kept iff one of its intervals lies inside [start, end]
        inside = any(start <= f.onset + k * inj.INTERVAL <= end for k in range(f.duration))
        assert (f in got.faults) == inside
    assert got.change_events and all(start <= e.applied_at <= end for e in got.change_events)
    gasps = inj.dying_gasps(whole, index, cfg, VAL)
    after = end + inj.INTERVAL
    alarms = inj.battery_alarms(whole, index, cfg, VAL, first_id=len(gasps) + 1)
    assert got.power_events == (
        *inj.gasps_in_window(got.faults, gasps, start, after),
        *inj.alarms_in_window(got.faults, alarms, start, after, longest=24),
    )
    assert {e.kind for e in got.power_events} == set(PowerKind)
    assert len({e.event_id for e in got.power_events}) == len(got.power_events)
    # the reports logged on these days: those of the whole schedule's reports that fall in them
    every = reports.generate(whole, index, report_cfg, VAL, cfg.seeds[VAL])
    assert got.field_reports == tuple(r for r in every if start <= r.reported_at <= end)


def test_window_keeps_a_kept_faults_change_from_before_the_window() -> None:
    push = replace(SITE_POWER, fault_type="config_push", onset=_at(0), change_id="CHG-1")
    early = ChangeEvent("CHG-1", "SITE-1", _at(0) - inj.INTERVAL)  # day before
    decoy = ChangeEvent("CHG-2", "SITE-2", _at(0) - inj.INTERVAL)
    late = replace(SITE_POWER, fault_id="f-9", onset=_at(200))
    kept, events = inj.in_window([push, late], [early, decoy], _at(0), _at(144))
    assert kept == (push,)
    assert events == [early]  # its own change comes along; a decoy outside the window does not


def test_window_keeps_a_kept_faults_gasp_from_before_the_window() -> None:
    lost = replace(SITE_POWER, onset=_at(0) - inj.INTERVAL)  # 23:50 the day before, still down
    own = PowerEvent("PWR-1", lost.root_node, lost.onset)
    false = PowerEvent("PWR-2", "SITE-2", _at(0) - inj.INTERVAL)
    inside = PowerEvent("PWR-3", "SITE-2", _at(3))
    got = inj.gasps_in_window([lost], [own, false, inside], _at(0), _at(144))
    assert got == (own, inside)  # its own gasp comes along; a false one before the window does not


def _battery(cfg: inj.Config, **changes: float) -> inj.Config:
    return cfg.model_copy(update={"battery": cfg.battery.model_copy(update=changes)})


def test_batteries_are_a_fixed_share_of_the_sites(index: topology.Index, cfg: inj.Config) -> None:
    some = inj.battery_sites(index, cfg)
    assert len(some) == 2  # 0.7 of three sites
    reseeded = cfg.model_copy(update={"seeds": {**cfg.seeds, VAL: 1}})
    assert inj.battery_sites(index, reseeded) == some  # the same sites in every schedule


def test_battery_alarms_come_before_the_site_goes_down_plus_false_ones(
    index: topology.Index, cfg: inj.Config
) -> None:
    faults = inj.schedule(VAL, index, cfg, loads=FLAT)
    lost = [f for f in faults if f.fault_type == "site_power"]
    sure = _battery(cfg, site_share=1.0, alarm_arrives=1.0, false_alarms_per_fault=0)
    every = inj.battery_alarms(faults, index, sure, VAL, first_id=9)
    assert lost and len(every) == len(lost)
    assert {e.kind for e in every} == {PowerKind.ON_BATTERY}
    assert sorted(e.event_id for e in every) == sorted(f"PWR-{9 + i}" for i in range(len(lost)))
    for f in lost:
        assert any(
            e.site_id == f.root_node and 3 <= (f.onset - e.sent_at) / inj.INTERVAL <= 24
            for e in every
        )
    never = _battery(cfg, site_share=1.0, alarm_arrives=0.0, false_alarms_per_fault=0)
    assert inj.battery_alarms(faults, index, never, VAL, first_id=1) == []
    false = inj.battery_alarms(faults, index, _battery(cfg, alarm_arrives=0.0), VAL, first_id=1)
    assert len(false) == len(faults) * cfg.battery.false_alarms_per_fault
    assert {e.site_id for e in false} <= set(inj.battery_sites(index, cfg))
    nowhere = _battery(cfg, site_share=0.0)
    assert inj.battery_alarms(faults, index, nowhere, VAL, first_id=1) == []


def test_batteries_shift_neither_the_schedule_nor_the_gasps(
    index: topology.Index, cfg: inj.Config
) -> None:
    faults, none = inj.schedule(VAL, index, cfg, loads=FLAT), _battery(cfg, site_share=0.0)
    assert inj.schedule(VAL, index, none, loads=FLAT) == faults
    assert inj.dying_gasps(faults, index, none, VAL) == inj.dying_gasps(faults, index, cfg, VAL)


def test_battery_alarms_from_the_hours_before_the_window_come_along() -> None:
    def alarm(n: int, at: int) -> PowerEvent:
        return PowerEvent(f"PWR-{n}", "SITE-1", _at(at), PowerKind.ON_BATTERY)

    too_old, before, inside, after = alarm(1, -25), alarm(2, -24), alarm(3, 5), alarm(4, 144)
    events = [too_old, before, inside, after]
    got = inj.alarms_in_window([], events, _at(0), _at(144), longest=24)
    assert got == (before, inside)
    running = replace(SITE_POWER, onset=_at(-2))  # down since before the window
    got = inj.alarms_in_window([running], events, _at(0), _at(144), longest=24)
    assert got == (too_old, before, inside)


def test_faults_only_rooted_where_there_are_cells(index: topology.Index) -> None:
    lonely = topology.Index([*index.nodes.values(), _node("SITE-9", "Site", "AGG-2")])
    assert "SITE-9" not in inj._roots(lonely, "Site")
    empty = topology.Index([_node("CORE-1", "Core", None)])
    with pytest.raises(inj.InjectorError, match="no Site with cells"):
        inj._roots(empty, "Site")


def test_cell_without_a_square_is_a_clear_error() -> None:
    with pytest.raises(inj.InjectorError, match="CELL-1-1 has no Milan square"):
        inj.effects([SITE_POWER], small_index(squares=False), FLAT, CFG)


def test_a_test_schedule_is_never_overwritten(tmp_path: Path, cfg: inj.Config) -> None:
    inj.write_ground_truth([], splits.Split.TEST, cfg, tmp_path, sources=SOURCES)
    with pytest.raises(inj.InjectorError, match="written once"):
        inj.write_ground_truth([], splits.Split.TEST, cfg, tmp_path, sources=SOURCES)
    inj.write_ground_truth([], VAL, cfg, tmp_path, sources=SOURCES)
    inj.write_ground_truth([], VAL, cfg, tmp_path, sources=SOURCES)  # validation may be redone


def test_a_hold_out_record_is_never_replaced_by_another_schedule(
    tmp_path: Path, index: topology.Index
) -> None:
    with inj.holdout():
        cfg = inj.load_config()
        faults = inj.schedule(VAL, index, cfg, loads=FLAT)
        path = inj.write_ground_truth(faults, VAL, cfg, tmp_path, sources=SOURCES)
        before = path.read_bytes()
        inj.write_ground_truth(faults, VAL, cfg, tmp_path, sources=SOURCES)  # the same: fine
        with pytest.raises(inj.InjectorError, match="never replaced"):
            inj.write_ground_truth(faults[1:], VAL, cfg, tmp_path, sources=SOURCES)
    assert path.read_bytes() == before


def test_replayed_schedule_must_match_its_ground_truth(
    tmp_path: Path, index: topology.Index, cfg: inj.Config, caplog: pytest.LogCaptureFixture
) -> None:
    faults = inj.schedule(VAL, index, cfg, loads=FLAT)
    fp = inj.fingerprint(faults)
    inj.check_schedule(tmp_path, VAL, cfg, fp)  # none written yet: a warning only
    assert "no ground truth" in caplog.text
    inj.write_ground_truth(faults, VAL, cfg, tmp_path, sources=SOURCES)
    inj.check_schedule(tmp_path, VAL, cfg, fp)  # same schedule: fine
    with pytest.raises(inj.InjectorError, match="differs from its ground truth"):
        inj.check_schedule(tmp_path, VAL, cfg, inj.fingerprint(faults[1:]))


def test_offline_telemetry_never_carries_the_faults() -> None:
    """Rule 6: detectors and tuning get rows and counts from `telemetry_for`, not labels."""
    fields = set(replay.Telemetry.__dataclass_fields__)
    assert "faults" not in fields and "n_faults" in fields


# --- effects ---------------------------------------------------------------------------------


def _traffic(squares: list[int], gaps: frozenset[tuple[int, int]] = frozenset()) -> pl.DataFrame:
    return traffic(DAY, {sq: [10.0] * 20 for sq in squares}, gaps=set(gaps))


def _apply(frame: pl.DataFrame, faults: list[inj.InjectedFault]) -> pl.DataFrame:
    """Inject with a stand-in KPI model that adds a constant latency (the real one: below)."""

    def model(d: pl.DataFrame) -> pl.DataFrame:
        return d.with_columns(pl.lit(20.0).alias("latency_ms"), pl.lit(0.1).alias("load_ratio"))

    return inj.inject(frame, inj.effects(faults, INDEX, FLAT, CFG), model)


def test_effects_land_only_on_the_faulted_cells_and_window() -> None:
    out = _apply(_traffic([1, 2, 3, 4]), [replace(SITE_POWER, traffic_factor=0.02)])
    hit = (pl.col("square_id") <= 3) & pl.col("interval_start").is_between(
        _at(10), _at(12), closed="both"
    )
    assert out.filter(hit)["internet"].to_list() == pytest.approx([0.2] * 9)
    assert set(out.filter(~hit)["internet"].to_list()) == {10.0}


def test_ramp_reaches_full_effect_gradually() -> None:
    f = replace(SITE_POWER, cells=("CELL-1-1",), traffic_factor=0.5, latency_factor=2.0)
    fx = inj.effects([replace(f, duration=4, ramp=3)], INDEX, FLAT, CFG).sort("interval_start")
    assert fx["traffic_mult"].to_list() == pytest.approx([1 - 0.5 / 3, 1 - 1 / 3, 0.5, 0.5])
    assert fx["latency_mult"].to_list() == pytest.approx([1 + 1 / 3, 1 + 2 / 3, 2.0, 2.0])


def test_overlapping_effects_multiply() -> None:
    a = replace(SITE_POWER, cells=("CELL-1-1",), traffic_factor=0.5)
    fx = inj.effects([a, replace(a, fault_id="f-1")], INDEX, FLAT, CFG)
    assert fx["traffic_mult"].to_list() == pytest.approx([0.25] * 3)


def test_no_values_created_on_a_data_gap() -> None:
    f = replace(SITE_POWER, cells=("CELL-1-1",), traffic_factor=2.0)
    out = _apply(_traffic([1], gaps=frozenset({(1, 11)})), [f])
    assert out.filter(pl.col("interval_start") == _at(11))["internet"].to_list() == [0.0]


def test_replay_scales_traffic_before_and_latency_after_the_kpi_model() -> None:
    params = kpi_model.load_params()
    cells = {sq: c for c, sq in CELL_SQUARES.items()}
    sites = {c: c.rsplit("-", 1)[0].replace("CELL", "SITE") for c in CELL_SQUARES}
    calib = {"capacity": dict.fromkeys(CELL_SQUARES, 100.0)}  # fixed capacity, no fitting
    f = replace(SITE_POWER, cells=("CELL-1-1",), traffic_factor=2.0, latency_factor=1.5)
    fx = inj.effects([f], INDEX, FLAT, CFG)
    plain, _ = replay.build_rows(_traffic([1]), cells, sites, calib, params)
    faulted, _ = replay.build_rows(_traffic([1]), cells, sites, calib, params, fault_effects=fx)
    in_win = pl.col("interval_start").is_between(_at(10), _at(12), closed="both")
    p, q = plain.filter(in_win), faulted.filter(in_win)
    assert q["internet"].to_list() == pytest.approx([20.0] * 3)  # traffic x2
    assert (q["load_ratio"] / p["load_ratio"]).to_list() == pytest.approx([2.0] * 3)  # via model
    assert (q["latency_ms"] > p["latency_ms"] * 1.5).all()  # higher load, then x1.5
    assert faulted.filter(~in_win).equals(plain.filter(~in_win))
    assert faulted.columns == plain.columns


# --- overload: demand against capacity (milestone 15) -----------------------------------------


def _under(mult: float, f: inj.InjectedFault = SITE_POWER) -> tuple[pl.DataFrame, pl.DataFrame]:
    """CELL-1-1 at a tenth of its capacity (interval 11: 1.2 times it), without a fault and with
    traffic x `mult` in intervals 10-12, both through the real KPI model."""
    params = kpi_model.load_params()
    cells = {sq: c for c, sq in CELL_SQUARES.items()}
    sites = {c: c.rsplit("-", 1)[0].replace("CELL", "SITE") for c in CELL_SQUARES}
    calib = {"capacity": dict.fromkeys(CELL_SQUARES, 100.0)}
    frame = traffic(DAY, {1: [10.0] * 11 + [120.0] + [10.0] * 8})
    fx = inj.effects([replace(f, cells=("CELL-1-1",), traffic_factor=mult)], INDEX, FLAT, CFG)
    window = pl.col("interval_start").is_between(_at(10), _at(12), closed="both")
    plain, _ = replay.build_rows(frame, cells, sites, calib, params)
    faulted, _ = replay.build_rows(frame, cells, sites, calib, params, fault_effects=fx)
    return plain.filter(window), faulted.filter(window)


def test_a_cell_carries_at_most_its_capacity_or_its_normal_traffic() -> None:
    plain, jam = _under(15.0)  # demand 1.5, 18 and 1.5 times the capacity
    assert jam["load_ratio"].to_list() == pytest.approx([1.0, 1.2, 1.0])
    assert jam["internet"].to_list() == pytest.approx([100.0, 120.0, 100.0])
    # the other activity is cut by the same share: x15 demanded, 1/1.5 of it carried
    assert jam["call_in"][0] == pytest.approx(plain["call_in"][0] * 10)
    assert jam["call_in"][1] == pytest.approx(plain["call_in"][1])


def test_latency_and_drops_follow_the_demand_not_the_carried_traffic() -> None:
    _, full = _under(10.0)  # demand exactly at the capacity
    _, jam = _under(15.0)
    assert full["load_ratio"][0] == jam["load_ratio"][0] == pytest.approx(1.0)
    assert jam["drop_rate"][0] > full["drop_rate"][0] * 1.1
    assert jam["latency_ms"][0] == pytest.approx(full["latency_ms"][0])  # the model's own ceiling


@pytest.mark.parametrize("mult", [0.0, 0.05, 0.6, 1.0])
def test_a_fault_that_adds_no_traffic_is_never_capped(mult: float) -> None:
    plain, hit = _under(mult)  # interval 11 is over the capacity without any fault
    for column in (*inj.telemetry.TRAFFIC_FIELDS, "load_ratio"):
        assert hit[column].to_list() == pytest.approx((plain[column] * mult).to_list())


def _starts(
    busy: list[list[float]], peak: float, duration: int = 3
) -> list[tuple[datetime, float]]:
    overload = CFG.types["congestion"].overload
    assert overload is not None
    slots = [_at(i) for i in range(len(busy[0]))]
    return inj._overload_starts(
        slots,
        busy,
        overload,
        limits=CFG.types["congestion"].traffic_factor,
        duration=duration,
        peak=peak,
    )


def test_an_overload_starts_only_where_the_factor_can_reach_the_capacity() -> None:
    quiet_then_busy = [0.1, 0.1, 0.5, 0.5, 0.5, 0.1]
    ((onset, factor),) = _starts([quiet_then_busy], peak=1.2)
    assert onset == _at(2) and factor == pytest.approx(2.4)
    assert _starts([quiet_then_busy], peak=1.6) == []  # would take x3.2


def test_an_overload_needs_half_of_the_cells_at_capacity() -> None:
    busy, half, quiet = [0.5] * 3, [0.4] * 3, [0.1] * 3
    assert len(_starts([busy, half, quiet], peak=1.3)) == 1  # 1.3 and 1.04: two of three
    assert _starts([busy, half, quiet], peak=1.2) == []  # 0.96: one of three
    assert len(_starts([busy, quiet], peak=1.2)) == 1  # one of two is half


def test_every_scheduled_congestion_fault_overloads_its_cells(
    index: topology.Index, cfg: inj.Config
) -> None:
    # busy from interval 60 to 100 of every UTC day, too quiet to overload outside it
    def usual(at: datetime) -> float:
        return 0.6 if 60 <= (at.hour * 60 + at.minute) // 10 < 100 else 0.05

    loads = replace(FLAT, cells=cell_loads(usual))
    jams = [f for f in inj.schedule(VAL, index, cfg, loads=loads) if f.fault_type == "congestion"]
    assert jams
    for f in jams:
        demand = [f.traffic_factor * usual(f.onset + k * inj.INTERVAL) for k in range(f.duration)]
        assert 1.1 <= max(demand) <= 1.8 and sum(d >= 1 for d in demand) >= 3
        assert f.traffic_factor <= 3


# --- outputs ---------------------------------------------------------------------------------


def test_ground_truth_file_and_sidecar(
    tmp_path: Path, index: topology.Index, cfg: inj.Config
) -> None:
    faults = inj.schedule(VAL, index, cfg, loads=FLAT)
    path = inj.write_ground_truth(faults, VAL, cfg, tmp_path, sources=SOURCES)
    assert path == tmp_path / "ground_truth" / f"validation-{cfg.seeds[VAL]}.parquet"
    gt = pl.read_parquet(path)
    assert gt.height == len(faults)
    row = gt.row(0, named=True)
    assert row["end"] - row["onset"] == faults[0].duration * inj.INTERVAL
    assert row["team"] == load_domain().fault(row["fault_type"]).team
    meta = json.loads(path.with_suffix(".meta.json").read_text())
    assert meta["synthetic"] is True and meta["fingerprint"] == inj.fingerprint(faults)
    assert meta["faults"] == len(faults) and meta["seed"] == cfg.seeds[VAL]


def test_main_refuses_test_split(
    caplog: pytest.LogCaptureFixture, monkeypatch: pytest.MonkeyPatch, index: topology.Index
) -> None:
    monkeypatch.setattr(inj.topology, "load_index", lambda _processed: index)
    assert inj.main(["--split", "test"]) == 1
    assert "final numbers" in caplog.text


# --- transport faults (milestone 10) ----------------------------------------------------------
# `small_index`: SITE-1 (single-homed) and SITE-2 (backup LNK-4 to AGG-2) under AGG-1; SITE-3
# under AGG-2; ring LNK-5; core uplinks LNK-6 (AGG-1) and LNK-7 (AGG-2).


def _effect(
    failed: set[str], cfg: inj.Config, loads: inj.transport_load.Loads = FLAT
) -> inj._Where:
    return inj._transport_effect(
        INDEX,
        frozenset(failed),
        cfg,
        loads=loads,
        window=inj._window(_at(10), 3),
        traffic_factor=0.0,
    )


def test_an_aggregation_node_failure_isolates_its_single_homed_sites(cfg: inj.Config) -> None:
    w = _effect({"AGG-1"}, cfg)
    assert (w.impact, w.isolated_sites, w.rerouted_sites) == (
        inj.Impact.ISOLATED,
        ("SITE-1",),
        ("SITE-2",),
    )
    # SITE-2's backup is as short as its main path: rerouted, but no slower
    assert w.reroute_latency == (1.0,)
    assert w.cells == w.noticed_cells == INDEX.cells_under("SITE-1")


def test_a_cut_rerouted_around_has_no_impact(cfg: inj.Config) -> None:
    for link in ("LNK-2", "LNK-4"):  # SITE-2's main uplink (rerouted) or its unused backup
        w = _effect({link}, cfg)
        assert (w.impact, w.cells, w.noticed_cells, w.isolated_sites) == (
            inj.Impact.NONE,
            (),
            (),
            (),
        )


def test_a_longer_reroute_adds_latency_and_degrades_when_large(cfg: inj.Config) -> None:
    # AGG-1's core uplink cut: SITE-1 and SITE-2 go round the ring, one hop more
    w = _effect({"LNK-6"}, cfg)
    assert w.rerouted_sites == ("SITE-1", "SITE-2")
    assert w.reroute_latency == pytest.approx((1.1, 1.1))
    assert w.impact is inj.Impact.NONE and w.noticed_cells == ()
    assert w.cells == (*INDEX.cells_under("SITE-1"), *INDEX.cells_under("SITE-2"))
    slow = cfg.model_copy(
        update={"transport": cfg.transport.model_copy(update={"hop_latency": 0.6})}
    )
    w = _effect({"LNK-6"}, slow)
    assert w.impact is inj.Impact.DEGRADED and w.noticed_cells == w.cells


def test_a_traffic_dip_under_min_effect_does_not_degrade(
    cfg: inj.Config, monkeypatch: pytest.MonkeyPatch
) -> None:
    # SITE-1 is kept for its reroute latency (1.1); a congestion dip too small for any KPI
    # (under `min_effect`) must not make the fault `degraded`
    dip = (1 - cfg.transport.min_effect / 2, 1.0)
    monkeypatch.setattr(inj.transport_load, "congestion", lambda *_a: {"SITE-1": dip})
    w = _effect({"LNK-6"}, cfg)
    assert w.impact is inj.Impact.NONE and w.congested_sites == ()


def test_compound_pairs_cut_off_a_site_neither_link_does_alone(cfg: inj.Config) -> None:
    pairs = INDEX.compound_pairs()
    assert ("LNK-2", "LNK-4") in pairs  # SITE-2's two uplinks
    assert ("LNK-6", "LNK-7") in pairs  # the core-uplink pair: everything
    assert ("LNK-1", "LNK-2") not in pairs  # SITE-1's cut alone already isolates SITE-1
    assert _effect({"LNK-2", "LNK-4"}, cfg).isolated_sites == ("SITE-2",)


def test_schedule_draws_link_cuts_compound_pairs_and_every_impact(cfg: inj.Config) -> None:
    many = cfg.model_copy(update={"faults_per_day": (8, 8)})
    faults = inj.schedule(VAL, INDEX, many, loads=FLAT)
    cuts = [f for f in faults if f.fault_type == "link_cut"]
    assert cuts and all(f.root_node in INDEX.links and f.root_level == "Link" for f in cuts)
    pairs = [f for f in cuts if f.second_root is not None]
    assert pairs and all((f.root_node, f.second_root) in INDEX.compound_pairs() for f in pairs)
    assert {f.impact for f in faults} == set(inj.Impact)
    for f in faults:  # a fault's cells are exactly where its effects land
        assert set(f.cells) == {c for per in inj._per_cell(f, INDEX, FLAT, CFG) for c in per}


def test_transport_faults_never_overlap_in_time(cfg: inj.Config) -> None:
    cut = replace(SITE_POWER, fault_type="link_cut", transport=True, cells=(), root_node="LNK-4")
    other = replace(cut, fault_id="f-1", root_node="LNK-5", cells=("CELL-3-1",))
    assert cut.overlaps(other)  # no shared cell, same time: still refused
    assert not cut.overlaps(replace(other, onset=_at(50)))
    assert not cut.overlaps(replace(SITE_POWER, fault_id="f-2", cells=("CELL-3-1",)))


def test_transport_effects_scale_isolated_traffic_and_rerouted_latency(cfg: inj.Config) -> None:
    w = _effect(
        {"LNK-6", "LNK-1"},
        cfg.model_copy(  # SITE-1 cut off, SITE-2 round the ring
            update={"transport": cfg.transport.model_copy(update={"hop_latency": 0.5})}
        ),
    )
    f = replace(
        SITE_POWER,
        fault_type="link_cut",
        transport=True,
        root_node="LNK-1",
        second_root="LNK-6",
        cells=w.cells,
        isolated_sites=w.isolated_sites,
        rerouted_sites=w.rerouted_sites,
        reroute_latency=w.reroute_latency,
        traffic_factor=0.02,
    )
    fx = inj.effects([f], INDEX, FLAT, CFG)
    by_square = {
        r["square_id"]: (r["traffic_mult"], r["latency_mult"]) for r in fx.iter_rows(named=True)
    }
    assert [by_square[sq] for sq in (1, 2, 3)] == [pytest.approx((0.02, 1.0))] * 3  # SITE-1
    assert [by_square[sq] for sq in (4, 5, 6)] == [pytest.approx((1.0, 1.5))] * 3  # SITE-2
    assert not {7, 8, 9} & by_square.keys()  # SITE-3 untouched


def test_rerouted_load_congests_the_surviving_uplink(cfg: inj.Config) -> None:
    # AGG-1's core uplink cut: all three sites' load (30) on AGG-2's uplink, sized for 10 x 1.25
    w = _effect({"LNK-6"}, cfg, flat_loads(**{"LNK-7": 12.5}))
    assert w.impact is inj.Impact.DEGRADED  # traffic lost above utilisation 1
    assert w.congested_sites == ("SITE-1", "SITE-2", "SITE-3")  # SITE-3 never rerouted
    assert w.rerouted_sites == ("SITE-1", "SITE-2")
    assert set(w.cells) == {c for s in ("SITE-1", "SITE-2", "SITE-3") for c in INDEX.cells_under(s)}
    assert w.noticed_cells == w.cells


def test_congestion_effects_land_on_every_site_through_the_element(cfg: inj.Config) -> None:
    tight = flat_loads(**{"LNK-7": 12.5})
    w = _effect({"LNK-6"}, cfg, tight)
    f = replace(
        SITE_POWER,
        fault_type="link_cut",
        transport=True,
        root_node="LNK-6",
        cells=w.cells,
        rerouted_sites=w.rerouted_sites,
        reroute_latency=w.reroute_latency,
        congested_sites=w.congested_sites,
        impact=w.impact,
    )
    fx = inj.effects([f], INDEX, tight, CFG)
    site3 = fx.filter(pl.col("square_id") == 7)  # CELL-3-1: not rerouted, only congested
    assert site3["traffic_mult"].to_list() == pytest.approx([12.5 / 30] * 3)  # carries 1/rho
    assert (site3["latency_mult"] > 1).all()


def test_a_change_below_min_effect_is_neither_applied_nor_recorded(cfg: inj.Config) -> None:
    # LNK-6 cut: LNK-7 at utilisation 30 / 37.3 = 0.805, just past the onset: x1.026 latency
    w = _effect({"LNK-6"}, cfg, flat_loads(**{"LNK-7": 30 / 0.805}))
    assert "SITE-3" not in w.congested_sites  # only congested, and by less than 5%
    assert not set(INDEX.cells_under("SITE-3")) & set(w.cells)
    assert w.rerouted_sites == ("SITE-1", "SITE-2")  # their extra hop (x1.1) still counts
    # a tighter element: the same fault slows SITE-3 by more than 5%
    assert "SITE-3" in _effect({"LNK-6"}, cfg, flat_loads(**{"LNK-7": 30 / 0.85})).congested_sites


def test_made_from_hashes_the_links_and_both_calibrations(tmp_path: Path) -> None:
    (tmp_path / "topology_links.csv").write_text("link_id,role,end_a,end_b\n")
    (tmp_path / "transport_calibration.json").write_text("{}\n")
    (tmp_path / "kpi_calibration.json").write_text("[]\n")
    got = inj.made_from(tmp_path)
    assert set(got) == {
        "topology_links_sha256",
        "transport_calibration_sha256",
        "kpi_calibration_sha256",
    }
    assert len(set(got.values())) == 3
