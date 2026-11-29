"""The correlator end to end: alarms -> incidents (`group`) -> ranked roots (`rank`). One
function for every caller (the offline report and tuning, and the streaming service, M3 Step 7),
so their incidents can only differ by their input."""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass
from datetime import datetime

from common.alarms import AlarmMessage
from correlation.group import Incident, group
from correlation.rank import Inputs, Ranking, rank


@dataclass(frozen=True)
class Correlated:
    incident: Incident
    ranking: Ranking


def correlate(
    messages: Sequence[AlarmMessage], inputs: Inputs, *, until: datetime
) -> list[Correlated]:
    """Group `messages` (`group`, `until` = data time reached) and rank each incident."""
    by_id = {m.alarm_id: m for m in messages}
    incidents = group(messages, inputs.index, settings=inputs.settings, until=until)
    return [Correlated(i, rank(i, [by_id[a] for a in i.alarm_ids], inputs)) for i in incidents]
