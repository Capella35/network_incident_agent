from __future__ import annotations

from correlation.group import group
from correlation.pipeline import correlate
from correlation.rank import Inputs, rank
from tests.correlation.conftest import SETTINGS, alarm, t
from tests.correlation.test_rank import each, evidence
from tests.factories import INDEX


def test_correlate_is_group_then_rank_with_each_incidents_alarms() -> None:
    batch = [alarm("CELL-1-1", i) for i in range(3)] + [alarm("CELL-2-1", 5)]  # 2 incidents
    inputs = Inputs(INDEX, evidence(each(["CELL-1-1"], range(3), traffic_ratio=0.0)), (), SETTINGS)
    got = correlate(batch, inputs, until=t(10))
    incidents = group(batch, INDEX, settings=SETTINGS, until=t(10))
    assert [c.incident for c in got] == incidents
    by_id = {a.alarm_id: a for a in batch}
    for c in got:
        assert c.ranking == rank(c.incident, [by_id[a] for a in c.incident.alarm_ids], inputs)
    assert [c.ranking.root.signature for c in got] == ["cell_outage", None]
