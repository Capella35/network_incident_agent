"""Grouping detector alarms into incidents (milestone 3, step 2; specs/04-correlation.md).

Alarms of one replay run and detector version, on cells under the same aggregation node of the
SYNTHETIC topology, chain into one incident while each is at most `window` intervals after the
incident's last alarm; a longer gap opens a new incident. An incident is settled once the data
time correlation has reached (`until`) is more than `settle` intervals past its last alarm; with
`settle >= window` (checked at load) no alarm *after* `until` could join it. Settling is the
correlator's state, not the human lifecycle (`specs/07-human-gate.md`, M4).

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
    aggregation_node: str
    alarm_ids: tuple[str, ...]  # in (interval, alarm ID) order
    affected_cells: tuple[str, ...]  # sorted, each once
    opened_at: datetime  # the first alarm's interval
    updated_at: datetime  # the last alarm's interval
    settled: bool
    detector_model_version: str
    correlator_version: str


@dataclass(frozen=True)
class _Key:
    run: str
    detector: str
    aggregation_node: str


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
    chains: list[tuple[_Key, list[AlarmMessage]]] = []
    open_chain: dict[_Key, list[AlarmMessage]] = {}
    for alarm in ordered:
        key = _Key(alarm.replay_run_id, alarm.detector_version, _aggregation_node(alarm, index))
        chain = open_chain.get(key)
        if chain is None or alarm.interval_start - chain[-1].interval_start > window:
            chain = open_chain[key] = []
            chains.append((key, chain))
        chain.append(alarm)
    version = correlator_version(settings)
    settle = settings.settle * INTERVAL
    return [
        _incident(key, chain, version, settled=until - chain[-1].interval_start > settle)
        for key, chain in chains
    ]


def _aggregation_node(alarm: AlarmMessage, index: Index) -> str:
    # The cell must hang off the alarm's site, or the incident would claim a cell under
    # another aggregation node.
    if alarm.cell_id not in index.nodes or index.parent(alarm.cell_id) != alarm.site_id:
        raise ValueError(
            f"alarm {alarm.alarm_id}: {alarm.cell_id} is not a cell of {alarm.site_id}"
        )
    return index.aggregation_node(alarm.site_id)


def _incident(key: _Key, chain: list[AlarmMessage], version: str, *, settled: bool) -> Incident:
    return Incident(
        incident_id=incident_id(key.run, chain[0].alarm_id, version),
        replay_run_id=key.run,
        aggregation_node=key.aggregation_node,
        alarm_ids=tuple(a.alarm_id for a in chain),
        affected_cells=tuple(sorted({a.cell_id for a in chain})),
        opened_at=chain[0].interval_start,
        updated_at=chain[-1].interval_start,
        settled=settled,
        detector_model_version=key.detector,
        correlator_version=version,
    )
