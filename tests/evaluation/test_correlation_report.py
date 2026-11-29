"""`evaluation.correlation_report.measure` on a 1-day fixture whose every number is worked out
by hand (milestone 3, step 4). Topology and `t(i)`: `tests/evaluation/conftest.py`.

Faults (SYNTHETIC)                                    Root      Window
FA site_power   CELL-1-1, CELL-1-2                    SITE-1    [10, 16)
FB backhaul     CELL-1-1, CELL-1-2, CELL-2-1          AGG-1     [40, 46)
FC cell_outage  CELL-3-1                              CELL-3-1  [60, 63)
FD congestion   CELL-2-1                              CELL-2-1  [80, 86)
FE cell_outage  CELL-1-2                              CELL-1-2  [41, 44)

Incidents (hand-ranked)   Cells          Alarms  Span      Matches (widened +-1)  #1, #2
I1                        1-1, 1-2       3       10..11    FA                     SITE-1, AGG-1
I2                        1-1, 1-2, 2-1  5       40..42    FB, FE (merge) -> FB   AGG-1, CORE-1
I3                        3-1            2       60..61    FC                     CELL-3-1, ...
I4                        2-1            1       80        FD                     CELL-2-1, ...
I5                        2-1            1       84        FD (FD split)          CELL-2-1, ...
I6                        3-1            1       100       none: false            CELL-3-1, ...
I7                        1-1, 1-2       2       14..15    FA (FA split)          AGG-1, SITE-1

I2 is graded against FB (3 shared cells, FE 1). Totals: 15 alarms, 7 incidents, compression
15/7 = 2.14; 1 false incident (1.00 per day). Multi-cell incidents: I1, I7 (FA), I2 (FB);
root #1: I1, I2 (2 of 3); #1-2: all 3. Merges: I2 (1 of 6 matched). Faults matched: FA, FB,
FC, FD, FE (5); splits: FA, FD (2 of 5).
"""

from __future__ import annotations

import polars as pl
import pytest

from common.changes import ChangeEvent
from correlation.evidence import COLUMNS
from correlation.group import Incident
from correlation.pipeline import Correlated, correlate
from correlation.rank import Candidate, Inputs, Ranking
from evaluation import correlation_report as cr
from tests.correlation.conftest import SETTINGS
from tests.evaluation.conftest import DAY, INDEX, fault, t

FAULTS = (  # rooted at their cells' lowest common ancestor (`conftest.fault`)
    fault("FA", "site_power", ("CELL-1-1", "CELL-1-2"), 10, 16),
    fault("FB", "backhaul", ("CELL-1-1", "CELL-1-2", "CELL-2-1"), 40, 46),
    fault("FC", "cell_outage", ("CELL-3-1",), 60, 63),
    fault("FD", "congestion", ("CELL-2-1",), 80, 86),
    fault("FE", "cell_outage", ("CELL-1-2",), 41, 44),
)


def _correlated(
    name: str, cells: tuple[str, ...], alarms: int, span: tuple[int, int], ranked: tuple[str, ...]
) -> Correlated:
    """An incident with `alarms` alarms on `cells` over `span`, its candidates `ranked` (only
    what `measure` reads is meaningful)."""
    incident = Incident(
        incident_id=f"INC-{name}",
        replay_run_id=cr.RUN,
        aggregation_node="AGG-1",
        alarm_ids=tuple(f"{name}-{i}" for i in range(alarms)),
        affected_cells=cells,
        opened_at=t(span[0]),
        updated_at=t(span[1]),
        settled=True,
        detector_model_version="detector/1",
        correlator_version="correlation/test",
    )
    candidates = tuple(Candidate(n, "", 0.0, None, (), 0.0, 0.0) for n in ranked)
    return Correlated(incident, Ranking(candidates, ()))


CORRELATED = (
    _correlated("I1", ("CELL-1-1", "CELL-1-2"), 3, (10, 11), ("SITE-1", "AGG-1", "CORE-1")),
    _correlated("I2", ("CELL-1-1", "CELL-1-2", "CELL-2-1"), 5, (40, 42), ("AGG-1", "CORE-1")),
    _correlated("I3", ("CELL-3-1",), 2, (60, 61), ("CELL-3-1", "SITE-3")),
    _correlated("I4", ("CELL-2-1",), 1, (80, 80), ("CELL-2-1", "SITE-2")),
    _correlated("I5", ("CELL-2-1",), 1, (84, 84), ("CELL-2-1", "SITE-2")),
    _correlated("I6", ("CELL-3-1",), 1, (100, 100), ("CELL-3-1", "SITE-3")),
    _correlated("I7", ("CELL-1-1", "CELL-1-2"), 2, (14, 15), ("AGG-1", "SITE-1", "CORE-1")),
)


def test_every_number_matches_the_hand_count() -> None:
    r = cr.measure(CORRELATED, FAULTS, days=[DAY])
    assert (r.alarms, r.incidents, r.false_incidents) == (15, 7, 1)
    assert r.compression == pytest.approx(15 / 7)
    assert r.false_per_day == 1.0
    assert r.overall == cr.Counts(
        incidents=6,
        alarms=14,
        merges=1,
        multi_cell=3,
        root_first=2,
        root_top2=3,
        faults=5,
        splits=2,
        multi_faults=2,  # FA, FB
        multi_faults_first=1,  # FB (I2); FA's I7 ranks AGG-1 first
    )
    assert r.by_type == {
        "backhaul": cr.Counts(1, 5, 1, 1, 1, 1, 1, 0, 1, 1),
        "cell_outage": cr.Counts(1, 2, 0, 0, 0, 0, 2, 0),
        "config_push": cr.Counts(),
        "congestion": cr.Counts(2, 2, 0, 0, 0, 0, 1, 1),
        "site_power": cr.Counts(2, 5, 0, 2, 1, 2, 1, 1, 1, 0),
    }


def test_render_shows_the_hand_checked_numbers() -> None:
    md = cr.render(
        cr.measure(CORRELATED, FAULTS, days=[DAY]), {"Champion": "x"}, m2_false_per_day=3.0
    )
    assert "- Alarms: 15; incidents: 7; compression 2.14 alarms per incident." in md
    assert (
        "False incidents: 1 (1.00 per day; the provisional M2 grouping of the same alarms: 3.00"
        in md
    )
    assert "| site_power | 2 | 2.50 | 2 | 50.0% | 100.0% | 0.0% | 1 | 100.0% | 1 | 0.0% |" in md
    assert "| config_push | 0 | n/a | 0 | n/a | n/a | n/a | 0 | n/a | 0 | n/a |" in md
    assert "| **overall** | 6 | 2.33 | 3 | 66.7% | 100.0% | 16.7% | 5 | 40.0% | 2 | 50.0% |" in md
    assert "SYNTHETIC" in md


def test_mlflow_metrics_carry_the_rates() -> None:
    m = cr.mlflow_metrics(cr.measure(CORRELATED, FAULTS, days=[DAY]))
    assert m["correlation.overall.root_first_rate"] == pytest.approx(2 / 3)
    assert m["correlation.overall.split_rate"] == pytest.approx(0.4)
    assert m["correlation.false_per_day"] == 1.0
    assert m["correlation.overall.fault_root_first_rate"] == 0.5
    assert "correlation.config_push.root_first_rate" not in m  # no multi-cell incident: n/a


def test_detector_alarm_rows_are_stamped_grouped_and_ranked() -> None:
    rows = pl.DataFrame(
        {
            "cell_id": ["CELL-1-1", "CELL-1-2", "CELL-3-1"],
            "site_id": ["SITE-1", "SITE-1", "SITE-3"],
            "interval_start": [t(10), t(10), t(10)],
            "score": [5.0, 4.0, 3.0],
            "kpis": [["traffic_internet"]] * 3,
        }
    )
    evidence = pl.DataFrame(
        [
            {
                "cell_id": c,
                "interval_start": t(10),
                "traffic_ratio": 0.0,
                "load_ratio": 0.1,
                "load_vs_baseline": 1.0,
            }
            for c in ("CELL-1-1", "CELL-1-2", "CELL-2-1", "CELL-3-1")
        ]
    ).select(COLUMNS)
    inputs = Inputs(INDEX, evidence, (ChangeEvent("CHG-1", "SITE-1", t(9)),), SETTINGS)
    batch = cr.messages(rows, run=cr.RUN, detector="detector/1")
    got = correlate(batch, inputs, until=t(30))
    roots = sorted(
        (c.incident.affected_cells, c.ranking.root.node_id, c.ranking.root.signature) for c in got
    )
    assert roots == [
        (("CELL-1-1", "CELL-1-2"), "SITE-1", "site_power"),
        (("CELL-3-1",), "CELL-3-1", "cell_outage"),
    ]
    assert {c.incident.replay_run_id for c in got} == {cr.RUN}
    assert {m.alarm_id for m in batch} == {
        a for c in got for a in c.incident.alarm_ids
    }  # IDs as the streaming job stamps them (`scoring.stamp`)


def test_misranked_multi_cell_incidents_are_diagnosed() -> None:
    """I7 holds all of FA's cells but ranks AGG-1 above FA's root SITE-1: scoring; FA is also
    split (I1, I7). The other multi-cell incidents (I1, I2) rank their root first."""
    r = cr.measure(CORRELATED, FAULTS, days=[DAY])
    (m,) = r.misranks
    assert (m.incident_id, m.fault_id, m.cause, m.true_root, m.true_rank, m.top, m.split) == (
        "INC-I7",
        "FA",
        cr.Cause.SCORING,
        "SITE-1",
        2,
        "AGG-1",
        True,
    )
    md = cr.render(r, {}, m2_false_per_day=0.0)
    assert "merge: 0, split: 0, missed: 0, scoring: 1; total 1." in md
    assert "| INC-I7 | FA | site_power | scoring | SITE-1 Site (2) | AGG-1  (none) | yes |" in md
    assert cr.misranks_csv(r).splitlines()[0].startswith("incident_id,fault_id,fault_type,cause")


def test_merge_split_and_missed_cells_are_told_apart() -> None:
    """M matches FB and FE (merge). P holds only CELL-1-1 of FA: missed while no other incident
    holds FA's other cell, split once Q (CELL-1-2) does."""
    merged = _correlated("M", ("CELL-1-1", "CELL-1-2", "CELL-2-1"), 3, (40, 41), ("CORE-1",))
    partial = _correlated("P", ("CELL-1-1",), 1, (12, 12), ("CELL-1-1", "SITE-1"))
    rest = _correlated("Q", ("CELL-1-2",), 1, (13, 13), ("CELL-1-2", "SITE-1"))
    alone = cr.measure((merged, partial), FAULTS, days=[DAY])
    assert [(m.fault_id, m.cause, m.true_rank) for m in alone.misranks] == [
        ("FB", cr.Cause.MERGE, None),
        ("FA", cr.Cause.MISSED, 2),
    ]
    both = cr.measure((partial, rest), FAULTS, days=[DAY])
    assert [m.cause for m in both.misranks] == [cr.Cause.SPLIT, cr.Cause.SPLIT]
    # A second incident on the same cell holds none of the missing cell: still missed.
    again = _correlated("R", ("CELL-1-1",), 1, (14, 14), ("CELL-1-1", "SITE-1"))
    repeat = cr.measure((partial, again), FAULTS, days=[DAY])
    assert [(m.cause, m.split) for m in repeat.misranks] == [(cr.Cause.MISSED, True)] * 2


def test_misranks_csv_has_a_header_when_nothing_is_misranked() -> None:
    r = cr.measure(CORRELATED[:1], FAULTS, days=[DAY])  # I1 ranks its root first
    assert r.misranks == ()
    assert cr.misranks_csv(r).startswith("incident_id,fault_id,fault_type,cause,")
