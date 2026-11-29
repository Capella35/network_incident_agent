"""Shared fixtures for the correlator's tests: alarms on the small SYNTHETIC topology in
`tests.factories` (AGG-1: SITE-1 = CELL-1-1, CELL-1-2; SITE-2 = CELL-2-1; AGG-2: SITE-3 =
CELL-3-1), `t(i)` = the i-th 10-minute interval from `ALARM_AT`."""

from __future__ import annotations

from datetime import datetime

from common.alarms import AlarmMessage
from common.telemetry import INTERVAL
from correlation.config import Settings
from correlation.group import Incident, group
from tests.factories import ALARM_AT, INDEX, alarm_message

SETTINGS = Settings.model_validate(
    {"window": 1, "settle": 6, "weights": {"signature": 1, "coverage": 1, "purity": 1}}
)


def t(i: int) -> datetime:
    return ALARM_AT + i * INTERVAL


def alarm(cell: str, i: int, *, run: str = "run-1", detector: str = "detector/1") -> AlarmMessage:
    return alarm_message(run=run, at=t(i), cell_id=cell, detector_version=detector)


def correlate(batch: list[AlarmMessage], until: int = 100) -> list[Incident]:
    return group(batch, INDEX, settings=SETTINGS, until=t(until))
