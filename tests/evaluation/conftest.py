"""A hand-made 1-day fixture whose every number is worked out by hand (milestone 2, step 5).

Topology (SYNTHETIC): AGG-1 -> SITE-1 (CELL-1-1, CELL-1-2), SITE-2 (CELL-2-1); AGG-2 -> SITE-3
(CELL-3-1). `t(i)` = the i-th 10-minute interval of the validation day DAY (UTC).

Fault  Type         Cells          Window      Alarms on its cells (widened +-1)  Outcome
F1     cell_outage  1-1            [10, 13)    11                                  hit, delay 1
F2     site_power   1-1, 1-2       [30, 40)    29 (1-2, one early), 30 (1-1)       hit, delay 0
F3     backhaul     1-1, 1-2, 2-1  [60, 66)    66 (2-1, at end: tolerance)         late hit, delay 6
F4     congestion   3-1            [80, 84)    none                                miss, censored 4
F5     config_push  3-1            [100, 103)  none; all 3 rows are gaps           unobservable
F6     congestion   2-1            [120, 126)  121                                 hit, delay 1
F7     cell_outage  1-1            [122, 125)  122 (same incident as F6's alarm)   hit, delay 0

Censoring: the last delay that could still match, end + 1 - onset - 1 (F4: 85 - 80 - 1 = 4).

Incidents (same aggregation node, consecutive alarms <= 1 interval apart): {11}, {29, 30},
{50 on 3-1: false}, {66}, {70, 71 on 1-1: false, F3's widened window ends at 67}, {73 on 2-1:
false, 2 intervals after 71}, {121, 122}. So 7 incidents, 3 false, 3.00 per day.
"""

from __future__ import annotations

from datetime import date, datetime

import polars as pl

from classification import columns as col
from classification import model
from correlation.group import Incident
from correlation.pipeline import Correlated
from correlation.rank import Candidate, Ranking
from evaluation import labels
from evaluation.correlation_report import RUN
from evaluation.ground_truth import Fault
from producer import milan
from producer.injector import Impact
from tests.classification.conftest import frame, row
from tests.factories import INDEX

DAY = date(2013, 12, 2)  # first validation day
SLOTS = milan.day_intervals(DAY)


def t(i: int) -> datetime:
    return SLOTS[i]


SITE = INDEX.cell_sites()


def fault(
    fid: str,
    ftype: str,
    cells: tuple[str, ...],
    start: int,
    end: int,
    *,
    impact: Impact = Impact.DEGRADED,
) -> Fault:
    """A fault rooted at its cells' lowest common ancestor."""
    root = INDEX.common_ancestors(cells)[0]
    node_type = INDEX.nodes[root].node_type
    return Fault(fid, ftype, cells, t(start), t(end), root, node_type, impact, None)


FAULTS = (
    fault("F1", "cell_outage", ("CELL-1-1",), 10, 13),
    fault("F2", "site_power", ("CELL-1-1", "CELL-1-2"), 30, 40),
    fault("F3", "backhaul", ("CELL-1-1", "CELL-1-2", "CELL-2-1"), 60, 66),
    fault("F4", "congestion", ("CELL-3-1",), 80, 84),
    fault("F5", "config_push", ("CELL-3-1",), 100, 103),
    fault("F6", "congestion", ("CELL-2-1",), 120, 126),
    fault("F7", "cell_outage", ("CELL-1-1",), 122, 125),
)

ALARM_AT = (
    ("CELL-1-1", 11),
    ("CELL-1-2", 29),
    ("CELL-1-1", 30),
    ("CELL-3-1", 50),
    ("CELL-2-1", 66),
    ("CELL-1-1", 70),
    ("CELL-1-1", 71),
    ("CELL-2-1", 73),
    ("CELL-2-1", 121),
    ("CELL-1-1", 122),
)
GAP_AT = (("CELL-3-1", 100), ("CELL-3-1", 101), ("CELL-3-1", 102))


def alarms(at: tuple[tuple[str, int], ...] = ALARM_AT) -> pl.DataFrame:
    """Rows shaped like `models.detectors.alarms` output."""
    return pl.DataFrame(
        {
            "cell_id": [c for c, _ in at],
            "site_id": [SITE[c] for c, _ in at],
            "interval_start": [t(i) for _, i in at],
            "score": [9.0] * len(at),
            "kpis": [["traffic_internet"]] * len(at),
        },
        schema={
            "cell_id": pl.String,
            "site_id": pl.String,
            "interval_start": pl.Datetime("ms", "UTC"),
            "score": pl.Float64,
            "kpis": pl.List(pl.String),
        },
    )


def gaps(at: tuple[tuple[str, int], ...] = GAP_AT) -> pl.DataFrame:
    return pl.DataFrame(
        {"cell_id": [c for c, _ in at], "interval_start": [t(i) for _, i in at]},
        schema={"cell_id": pl.String, "interval_start": pl.Datetime("ms", "UTC")},
    )


def _candidate(failed: str) -> Candidate:
    """A candidate naming `failed`: a node or link, or a compound pair as `LNK-1+LNK-2`."""
    first, *second = failed.split("+")
    return Candidate(first, "", 0.0, None, (), 0.0, 0.0, second[0] if second else None)


def correlated(
    name: str,
    cells: tuple[str, ...],
    alarms: int,
    span: tuple[int, int],
    ranked: tuple[str, ...],
    *,
    alarm_at: tuple[tuple[str, datetime], ...] = (),
) -> Correlated:
    """An incident with `alarms` alarms on `cells` over `span`, its candidates `ranked` (only
    what `measure` reads is meaningful; a compound pair as `LNK-1+LNK-2`). It is graded by
    `alarm_at`: unless given, every cell at every interval of `span`."""
    incident = Incident(
        incident_id=f"INC-{name}",
        replay_run_id=RUN,
        aggregation_nodes=("AGG-1",),
        alarm_ids=tuple(f"{name}-{i}" for i in range(alarms)),
        alarm_at=alarm_at or tuple((c, t(i)) for i in range(span[0], span[1] + 1) for c in cells),
        affected_cells=cells,
        opened_at=t(span[0]),
        updated_at=t(span[1]),
        settled=True,
        detector_model_version="detector/1",
        correlator_version="correlation/test",
    )
    candidates = tuple(_candidate(n) for n in ranked)
    return Correlated(incident, Ranking(candidates, ()))


def labeled_incidents(truth: list[str]) -> pl.DataFrame:
    """Hand-written incident feature rows `I-0`.. with true labels `truth`."""
    rows = frame([row(f"I-{i}", None) for i in range(len(truth))])
    return labels.with_truth(rows, truth, [[]] * len(truth))


def labeler_output(
    categories: list[str], violations: list[list[str]] | None = None
) -> pl.DataFrame:
    """A labeler's output for `I-0`..: `categories`, optional `violations`."""
    n = len(categories)
    return pl.DataFrame(
        {
            col.KEY: [f"I-{i}" for i in range(n)],
            col.CATEGORY: categories,
            col.SEVERITY: [None] * n,
            col.TEAM: [None] * n,
            col.CONFIDENCE: [None] * n,
            col.VIOLATIONS: violations or [[] for _ in range(n)],
        },
        schema=model.OUTPUT,
    )
