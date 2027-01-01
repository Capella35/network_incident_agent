"""`evaluation.labels`: an incident's label is the type of the fault it is graded against, or
the "nothing wrong" type; the summary's counts (milestone 4, step 3). Topology and `t(i)`:
`tests/evaluation/conftest.py`; faults SYNTHETIC."""

from __future__ import annotations

from contextlib import nullcontext
from dataclasses import replace
from pathlib import Path
from types import SimpleNamespace

import polars as pl
import pytest

from classification import columns as col
from common import splits
from common.domain import load_domain
from common.reports import FieldReport
from evaluation import correlation_report, ground_truth, labels, metrics
from evaluation.ground_truth import Fault
from producer.injector import Impact
from streaming import offline
from tests.correlation.conftest import MESH, alarm, alarms, each, inputs, t
from tests.evaluation.conftest import correlated, fault
from tests.factories import INDEX, alarm_frame, flat_baseline

SITE_POWER = fault("FA", "site_power", ("CELL-1-1", "CELL-1-2"), 10, 16)
BACKHAUL = fault("FB", "backhaul", ("CELL-1-1", "CELL-1-2", "CELL-2-1"), 40, 46)
OUTAGE = fault("FE", "cell_outage", ("CELL-1-2",), 41, 44)
FAULTS = (SITE_POWER, BACKHAUL, OUTAGE)


def label(cells: tuple[str, ...], span: tuple[int, int]) -> str | None:
    return labels.label_of(metrics.grade(correlated("I", cells, 1, span, ()).incident, FAULTS))


def test_an_incident_is_labeled_with_its_matched_faults_type() -> None:
    assert label(("CELL-1-1", "CELL-1-2"), (10, 11)) == "site_power"
    # Matching widens the fault by one interval each side, as the M2 rule does.
    assert label(("CELL-1-1",), (16, 16)) == "site_power"


def test_a_merge_takes_the_fault_sharing_the_most_cells() -> None:
    assert label(("CELL-1-1", "CELL-1-2", "CELL-2-1"), (40, 42)) == "backhaul"  # not FE (1 cell)


def test_an_incident_matching_no_fault_is_labeled_no_fault() -> None:
    assert label(("CELL-1-1",), (100, 100)) == load_domain().no_fault()  # no fault then
    assert label(("CELL-3-1",), (10, 11)) == load_domain().no_fault()  # no fault there


def test_the_test_weeks_are_refused(tmp_path: Path) -> None:
    with pytest.raises(ValueError, match="Rule 7"):
        labels.labeled(tmp_path, splits.Split.TEST)
    with pytest.raises(SystemExit):
        labels.main(["--split", str(splits.Split.TEST)])


def test_summary_counts_classes_and_report_presence() -> None:
    real, false = "site_power", load_domain().no_fault()
    frame = pl.DataFrame(
        {
            labels.LABEL: [real, real, "backhaul", false, false],
            "n_reports": [1.0, 0.0, 2.0, 1.0, 0.0],
        }
    )
    text = labels.summary(labels.Labeled(splits.Split.TRAIN, frame, "1", "abc"))
    assert "| backhaul | 1 |" in text
    assert f"| {false} | 2 |" in text
    assert "| site_power | 2 |" in text
    assert "| false | 2 | 1 (50%) |" in text
    assert "| real | 3 | 2 (67%) |" in text
    assert "5 incidents" in text


SCHEDULE = "sched-1"
STORM = alarms(["CELL-1-1", "CELL-1-2"], range(2))  # a site_power storm on SITE-1, t(0)..t(1)
OUTAGE_EVIDENCE = each(["CELL-1-1", "CELL-1-2"], range(2), traffic_ratio=0.0)
FALSE_ALARM = alarm("CELL-3-1", 20)  # under AGG-2, where nothing is wrong


def fake_pipeline(monkeypatch: pytest.MonkeyPatch, *, scored_schedule: str = SCHEDULE) -> None:
    """`labeled`'s inputs, faked: the champion's alarms (STORM + FALSE_ALARM), the evidence, a
    report on SITE-1, and the ground truth (one site_power fault). The correlator and the
    features are the real ones."""
    reference = flat_baseline(INDEX.of_type(INDEX.cell_type))
    found = alarm_frame(*STORM, FALSE_ALARM)
    champ = SimpleNamespace(
        version="7",
        validation=SimpleNamespace(reference=reference),
        alarms=found,
        fault_schedule=scored_schedule,
    )
    champion = SimpleNamespace(version="7", package=SimpleNamespace(tuned=None))
    monkeypatch.setattr(
        labels.validation_report, "champion_scored", lambda _d, *, new_schedule: nullcontext(champ)
    )
    monkeypatch.setattr(labels.validation_report, "loaded_champion", lambda: nullcontext(champion))
    monkeypatch.setattr(labels.validation_report, "require_packaged_with", lambda *_a: None)
    monkeypatch.setattr(
        labels.offline,
        "features_for",
        lambda *_a, **_k: offline.OfflineFeatures(
            pl.DataFrame(), (), 1, reference, scored_schedule
        ),
    )
    monkeypatch.setattr(labels.tune, "tuned_alarms", lambda *_a: (None, found))
    monkeypatch.setattr(
        labels.data_prep, "require_processed_days", lambda _d, split: splits.days(split)[:1]
    )
    report = FieldReport("RPT-1", "SITE-1", t(0), "customers say no service")
    context = correlation_report.Context(inputs(OUTAGE_EVIDENCE), (report,), SCHEDULE)
    monkeypatch.setattr(labels.correlation_report, "context_for", lambda *_a, **_k: context)
    truth_fault = Fault(
        "F1",
        "site_power",
        ("CELL-1-1", "CELL-1-2"),
        t(0),
        t(2),
        "SITE-1",
        INDEX.site_type,
        Impact.ISOLATED,
        None,
    )
    truth = ground_truth.GroundTruth((truth_fault,), SCHEDULE)
    monkeypatch.setattr(labels.ground_truth, "read", lambda *_a: truth)


def test_labeled_joins_each_incidents_label_to_its_feature_row(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    fake_pipeline(monkeypatch)
    out = labels.labeled(Path("data"), splits.Split.VALIDATION)
    rows = out.frame.sort("n_cells").select(labels.LABEL, "n_cells", "n_reports").rows()
    assert rows == [(load_domain().no_fault(), 1.0, 0.0), ("site_power", 2.0, 1.0)]
    assert (out.champion_version, out.fault_schedule) == ("7", SCHEDULE)
    assert out.frame[col.KEY].n_unique() == 2


def test_labeled_refuses_alarms_scored_on_another_schedule(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    fake_pipeline(monkeypatch, scored_schedule="sched-0")
    for split in labels.SPLITS:
        with pytest.raises(ValueError, match="schedule changed"):
            labels.labeled(Path("data"), split)


def _predicted(keys: list[str], categories: list[str]) -> pl.DataFrame:
    return pl.DataFrame({col.KEY: keys, col.CATEGORY: categories})


def test_mislabels_count_other_categories_overall_and_per_true_category() -> None:
    nothing = load_domain().no_fault()
    truth = pl.DataFrame(
        {
            col.KEY: ["a", "b", "c", "d"],
            labels.LABEL: ["site_power", "site_power", "backhaul", nothing],
            labels.TWINS: [["link_cut"], ["link_cut"], [], []],
        }
    )
    found = labels.mislabels(
        truth, _predicted(["d", "c", "b", "a"], [nothing, "backhaul", "cell_outage", "site_power"])
    )
    assert (found.overall.wrong, found.overall.total, found.overall.rate) == (1, 4, 0.25)
    assert found.by_category["site_power"] == labels.Rate(1, 2)  # cell_outage: not its twin
    assert found.by_category["congestion"] == labels.Rate(0, 0)  # no incident: no rate
    metrics = found.mlflow_metrics()
    assert metrics["mislabel_rate"] == 0.25
    assert (metrics["mislabel_rate_site_power"], metrics["incidents_site_power"]) == (0.5, 2.0)
    assert "mislabel_rate_congestion" not in metrics
    assert metrics["incidents_congestion"] == 0.0
    with pytest.raises(ValueError, match="not for the labeled incidents"):
        labels.mislabels(truth, _predicted(["a"], ["site_power"]))


def test_a_label_naming_a_twin_is_still_a_mislabel_but_counted_apart() -> None:
    truth = pl.DataFrame(
        {
            col.KEY: ["a", "b"],
            labels.LABEL: ["site_power", "link_cut"],
            labels.TWINS: [["link_cut"], ["site_power"]],
        }
    )
    found = labels.mislabels(truth, _predicted(["a", "b"], ["link_cut", "link_cut"]))
    assert found.overall == labels.Rate(1, 2, twin=1)
    assert found.by_category["site_power"].excusing_twins() == labels.Rate(0, 1)
    assert found.mlflow_metrics()["mislabels_twin"] == 1.0
    table = "\n".join(labels.mislabel_table(found, found))
    assert "| **overall** | 1/2 (50.0%) | 1/2 (50.0%) | 0/2 (0.0%) | 0/2 (0.0%) |" in table


def test_twins_are_the_other_types_rooted_at_a_failure_with_the_same_footprint() -> None:
    def fault(fault_type: str, root: str, level: str) -> Fault:
        return replace(SITE_POWER, fault_type=fault_type, root_node=root, root_level=level)

    # On MESH: SITE-1's only uplink is LNK-1; AGG-1 down isolates SITE-1 alone (SITE-2 has a
    # backup), as does cutting LNK-5 and LNK-6 together.
    assert labels.twins_of(fault("site_power", "SITE-1", "Site"), MESH) == ["backhaul", "link_cut"]
    assert labels.twins_of(fault("link_cut", "LNK-1", "Link"), MESH) == ["backhaul", "site_power"]
    # SITE-2 has one cell, and its two uplinks cut together isolate it alone
    assert labels.twins_of(fault("site_power", "SITE-2", "Site"), MESH) == [
        "cell_outage",
        "link_cut",
    ]
    assert labels.twins_of(fault("config_push", "SITE-1", "Site"), MESH) == []  # not a loss
    assert labels.twins_of(fault("cell_outage", "CELL-1-1", "Cell"), MESH) == []
    assert labels.twins_of(None, MESH) == []  # a false incident


def test_an_unclear_incident_is_in_no_rate_and_the_earlier_rule_can_be_scored_too() -> None:
    truth = pl.DataFrame(
        {
            col.KEY: ["a", "b"],
            labels.LABEL: ["site_power", None],
            labels.TWINS: [["link_cut"], []],
            labels.BY_CELLS: ["link_cut", "cell_outage"],
        }
    )
    said = _predicted(["a", "b"], ["site_power", "site_power"])
    found = labels.mislabels(truth, said)
    assert (found.overall, found.unclear) == (labels.Rate(0, 1), 1)
    before = labels.mislabels(truth, said, truth=labels.BY_CELLS)
    assert (before.overall, before.unclear) == (labels.Rate(2, 2), 0)


def test_unclear_incidents_are_left_out_of_the_labeled_frame_and_counted(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    fake_pipeline(monkeypatch)
    schedule = labels.ground_truth.read(Path("data"), splits.Split.VALIDATION)
    (power,) = schedule.faults  # the same cells and times, another type: no telling them apart
    twice = replace(schedule, faults=(power, replace(power, fault_id="F2", fault_type="backhaul")))
    monkeypatch.setattr(labels.ground_truth, "read", lambda *_a: twice)
    out = labels.labeled(Path("data"), splits.Split.VALIDATION)
    assert out.frame[labels.LABEL].to_list() == [load_domain().no_fault()]
    assert out.unclear == 1
    assert "1 incidents, and 1 unclear" in labels.summary(out)
