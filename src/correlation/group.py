"""Grouping detector alarms into incidents (milestone 3, step 2; specs/04-correlation.md).

Alarms of one replay run and detector version, in the same **transport segment** of the
SYNTHETIC topology, chain into one incident while each is at most `window` intervals after the
incident's last alarm; a longer gap opens a new incident. An alarm's segment (milestone 10) is
the aggregation nodes its site's uplinks reach (its own, and a backup's); it joins every open
incident holding one of those nodes, and incidents it joins become one: through a backup, one
failure can make sites under two aggregation nodes alarm together. Ring neighbours alone do not
join (they merged unrelated faults and split none; DECISIONS.md 2026-12-24): `make topology`
refuses a topology where a failure's sites would not join (`topology.split_failures`). Without
transport links this is the aggregation node, as in milestone 3.

An incident is settled once the data time correlation has reached (`until`) is more than
`settle` intervals past its last alarm; with `settle >= window` (checked at load) no alarm
*after* `until` could join it. Settling is the correlator's state, not the human lifecycle
(`specs/07-human-gate.md`, M4).

Incidents open only from detector output (Rule 6). One call's result depends only on the set of
alarms it is given, not their order or repeats (Kafka is at-least-once). IDs and membership are
stable only across calls that see the same alarms: an alarm arriving later with an earlier
interval can change an incident's first alarm (so its ID) or join a settled one. Correlating in
batches (milestone 3, step 7) must handle such late alarms itself.
"""

from __future__ import annotations

import uuid
from collections.abc import Iterable
from dataclasses import dataclass
from datetime import datetime

from common.alarms import AlarmMessage
from common.domain import load_domain
from common.telemetry import INTERVAL
from correlation.config import Settings, correlator_version
from producer.topology import Index

# Fixed for good: changing it changes every incident ID.
_NAMESPACE = uuid.UUID("5b0f3c2e-8a41-4d6f-9e27-3c1a7d9b4f60")


@dataclass(frozen=True)
class Incident:
    """One incident's grouping (root candidates come in Step 3). Times are data time."""

    incident_id: str
    replay_run_id: str
    aggregation_nodes: tuple[str, ...]  # sorted: those of its cells' sites
    alarm_ids: tuple[str, ...]  # in (interval, alarm ID) order
    alarm_at: tuple[tuple[str, datetime], ...]  # each alarm's cell and interval, as `alarm_ids`
    affected_cells: tuple[str, ...]  # sorted, each once
    opened_at: datetime  # the first alarm's interval
    updated_at: datetime  # the last alarm's interval
    settled: bool
    detector_model_version: str
    correlator_version: str


@dataclass
class _Chain:
    run: str
    detector: str
    nodes: set[str]  # the segment so far: every aggregation node its alarms' uplinks reach
    alarms: list[AlarmMessage]

    def takes(self, alarm: AlarmMessage, reach: tuple[str, ...]) -> bool:
        return (self.run, self.detector) == (
            alarm.replay_run_id,
            alarm.detector_version,
        ) and not self.nodes.isdisjoint(reach)


def incident_id(run: str, first_alarm_id: str, version: str) -> str:
    """`INC-<uuid5>` of (replay run, first alarm ID, correlator version)."""
    name = f"{run}|{first_alarm_id}|{version}"
    return load_domain().entity("Incident").make_id(uuid=uuid.uuid5(_NAMESPACE, name))


def group(
    alarms: Iterable[AlarmMessage], index: Index, *, settings: Settings, until: datetime
) -> list[Incident]:
    """Incidents from `alarms`, in (opened_at, first alarm ID) order. `until` is the data time
    correlation has reached (the latest interval seen, alarm or not); it only decides `settled`.
    Raises `ValueError` for an alarm whose cell and site are not in the topology together, or an
    `until` without a time zone or before the last alarm."""
    if until.tzinfo is None:
        raise ValueError(f"until {until} has no time zone")
    unique = {a.alarm_id: a for a in alarms}
    ordered = sorted(unique.values(), key=lambda a: (a.interval_start, a.alarm_id))
    if ordered and until < ordered[-1].interval_start:
        raise ValueError(f"until {until} is before the last alarm ({ordered[-1].interval_start})")
    window = settings.window * INTERVAL
    chains: list[_Chain] = []  # in the order they opened
    live: list[_Chain] = []  # those whose last alarm is at most `window` ago
    for alarm in ordered:
        live = [c for c in live if alarm.interval_start - c.alarms[-1].interval_start <= window]
        reach = _uplink_nodes(alarm, index)
        joined = [c for c in live if c.takes(alarm, reach)]
        if not joined:
            chain = _Chain(alarm.replay_run_id, alarm.detector_version, set(), [])
            chains.append(chain)
            live.append(chain)
        else:
            chain, *rest = joined  # the one opened first keeps the others' alarms
            for other in rest:
                chain.nodes |= other.nodes
                chain.alarms = sorted(
                    chain.alarms + other.alarms, key=lambda a: (a.interval_start, a.alarm_id)
                )
                chains.remove(other)
                live.remove(other)
        chain.nodes.update(reach)
        chain.alarms.append(alarm)
    version = correlator_version(settings)
    return [
        _incident(
            c,
            index,
            version,
            settled=is_settled(c.alarms[-1].interval_start, until, settings),
        )
        for c in sorted(chains, key=lambda c: (c.alarms[0].interval_start, c.alarms[0].alarm_id))
    ]


def is_settled(updated_at: datetime, until: datetime, settings: Settings) -> bool:
    """Whether an incident with its last alarm at `updated_at` takes no more alarms at `until`."""
    return until - updated_at > settings.settle * INTERVAL


def part(incident: Incident, alarms: Iterable[AlarmMessage], index: Index) -> Incident:
    """The incident some of `incident`'s alarms form (at least one; `correlation.split`): its ID
    from its own first alarm, settled as the whole."""
    ordered = sorted(alarms, key=lambda a: (a.interval_start, a.alarm_id))
    chain = _Chain(incident.replay_run_id, incident.detector_model_version, set(), ordered)
    return _incident(chain, index, incident.correlator_version, settled=incident.settled)


def _uplink_nodes(alarm: AlarmMessage, index: Index) -> tuple[str, ...]:
    # The cell must hang off the alarm's site, or the incident would claim a cell under
    # another aggregation node.
    if alarm.cell_id not in index.nodes or index.parent(alarm.cell_id) != alarm.site_id:
        raise ValueError(
            f"alarm {alarm.alarm_id}: {alarm.cell_id} is not a cell of {alarm.site_id}"
        )
    return index.uplink_nodes(alarm.site_id)


def _incident(chain: _Chain, index: Index, version: str, *, settled: bool) -> Incident:
    alarms = chain.alarms
    return Incident(
        incident_id=incident_id(chain.run, alarms[0].alarm_id, version),
        replay_run_id=chain.run,
        aggregation_nodes=tuple(sorted({index.aggregation_node(a.site_id) for a in alarms})),
        alarm_ids=tuple(a.alarm_id for a in alarms),
        alarm_at=tuple((a.cell_id, a.interval_start) for a in alarms),
        affected_cells=tuple(sorted({a.cell_id for a in alarms})),
        opened_at=alarms[0].interval_start,
        updated_at=alarms[-1].interval_start,
        settled=settled,
        detector_model_version=chain.detector,
        correlator_version=version,
    )
