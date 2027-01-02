"""The correlator end to end, offline: alarms -> incidents (`group`) -> one per cause, with
ranked roots (`split`, `rank`), for the report and tuning. The streaming service
(`correlation.service`) calls the same `group` and `split`, but only for final incidents, each
with its own evidence window; Step 8's parity check proves both give the same incidents
(`DECISIONS.md` 2026-11-29, M3 Step 7)."""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass
from datetime import datetime

from common.alarms import AlarmMessage
from correlation.group import Incident, group
from correlation.rank import Inputs, Ranking
from correlation.split import split


@dataclass(frozen=True)
class Correlated:
    incident: Incident
    ranking: Ranking
    # Streaming only: the incident a human had already acted on that holds alarms of the same cause
    continues: str | None = None


def correlate(
    messages: Sequence[AlarmMessage], inputs: Inputs, *, until: datetime
) -> list[Correlated]:
    """Group `messages` (`group`, `until` = data time reached), split each incident by cause and
    rank the parts (`split`)."""
    by_id = {m.alarm_id: m for m in messages}
    incidents = group(messages, inputs.index, settings=inputs.settings, until=until)
    return [
        Correlated(part, ranking)
        for i in incidents
        for part, ranking in split(i, [by_id[a] for a in i.alarm_ids], inputs)
    ]
