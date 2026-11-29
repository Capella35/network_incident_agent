"""The `telemetry.raw` message: one cell, one 10-minute interval (specs/02-telemetry.md).

Shared by the replay producer (milestone 1, step 7), the Postgres sink (step 8), and the Spark
job (milestone 2). Encoding: UTF-8 JSON, one object per Kafka message, with `schema_version`.

Traffic fields are REAL (Milan, scaled, summed over country codes). `load_ratio`, `latency_ms`
and `drop_rate` are MODELED from load (`producer.kpi_model`) and are null exactly when the source
had no row for the square and interval (`data_gap`).

Field names are checked against the domain model (`check_against_domain`), so the Milan field
list and the modeled-KPI catalog stay the single source (Rule 15).
"""

from __future__ import annotations

import math
from datetime import UTC, datetime, timedelta
from typing import Annotated, Literal
from zoneinfo import ZoneInfo

import polars as pl
from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

from common.domain import load_domain
from common.domain.loader import MILAN_FIELDS, KpiSource

SCHEMA_VERSION: Literal[1] = 1
TOPIC_RAW = "telemetry.raw"  # created by infra/kafka/create-topics.sh
TOPIC_DLQ = "telemetry.dlq"
INTERVAL_MINUTES = 10
INTERVAL = timedelta(minutes=INTERVAL_MINUTES)
LOCAL_TZ = ZoneInfo("Europe/Rome")  # the network's local time: Milan days, seasonal buckets

_Activity = Annotated[float, Field(ge=0.0, allow_inf_nan=False)]
_Modeled = Annotated[float | None, Field(default=None, ge=0.0, allow_inf_nan=False)]

TRAFFIC_FIELDS = ("sms_in", "sms_out", "call_in", "call_out", "internet")
MODELED_FIELDS = ("load_ratio", "latency_ms", "drop_rate")
# A telemetry row as offline and streaming code hold it (`producer.replay.telemetry_for` shape,
# run ID aside): typed, so a window whose MODELED values are all gaps (null) keeps Float64.
ROW_SCHEMA: dict[str, pl.DataType] = {
    "cell_id": pl.String(),
    "site_id": pl.String(),
    "interval_start": pl.Datetime("us", "UTC"),
    **{f: pl.Float64() for f in TRAFFIC_FIELDS},
    "data_gap": pl.Boolean(),
    **{f: pl.Float64() for f in MODELED_FIELDS},
}


def _check_topology_id(v: str, level: int) -> str:
    entity = load_domain().topology_types()[level]
    if not entity.matches(v):
        raise ValueError(f"not a {entity.name} id")
    return v


def check_cell_id(v: str) -> str:
    """A cell ID (the lowest topology level), else ValueError: a pydantic field validator."""
    return _check_topology_id(v, -1)


def check_site_id(v: str) -> str:
    return _check_topology_id(v, -2)


def check_interval_start(v: datetime) -> datetime:
    """Timezone-aware UTC on the interval grid, else ValueError."""
    if v.tzinfo is None or v.utcoffset() != UTC.utcoffset(None):
        raise ValueError("interval_start must be timezone-aware UTC")
    if v.second or v.microsecond or v.minute % INTERVAL_MINUTES:
        raise ValueError(f"interval_start must be on the {INTERVAL_MINUTES}-minute grid")
    return v.astimezone(UTC)


class TelemetryMessage(BaseModel):
    """One `telemetry.raw` message. Invalid rows raise `pydantic.ValidationError`."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    schema_version: Literal[1] = SCHEMA_VERSION
    replay_run_id: Annotated[str, Field(min_length=1, max_length=64)]
    cell_id: str
    site_id: str
    square_id: Annotated[int, Field(ge=1, le=10_000)]
    interval_start: datetime
    sms_in: _Activity
    sms_out: _Activity
    call_in: _Activity
    call_out: _Activity
    internet: _Activity
    data_gap: bool
    load_ratio: _Modeled
    latency_ms: Annotated[float | None, Field(default=None, gt=0.0, allow_inf_nan=False)]
    drop_rate: Annotated[float | None, Field(default=None, ge=0.0, le=1.0, allow_inf_nan=False)]

    _cell_id = field_validator("cell_id")(check_cell_id)
    _site_id = field_validator("site_id")(check_site_id)
    _utc_on_grid = field_validator("interval_start")(check_interval_start)

    @model_validator(mode="after")
    def _gap_rule(self) -> TelemetryMessage:
        modeled = [getattr(self, f) for f in MODELED_FIELDS]
        if self.data_gap and any(m is not None for m in modeled):
            raise ValueError("data_gap rows carry no modeled values")
        if not self.data_gap and any(m is None for m in modeled):
            raise ValueError("modeled values are required unless data_gap")
        if self.data_gap and any(getattr(self, f) != 0.0 for f in TRAFFIC_FIELDS):
            raise ValueError("data_gap rows have zero traffic")
        return self

    def key(self) -> str:
        return message_key(self.cell_id, self.interval_start)

    def to_json(self) -> bytes:
        return self.model_dump_json().encode("utf-8")


def local_day_start(t: datetime) -> datetime:
    """The start of `t`'s local (Europe/Rome) day, in `t`'s time zone; `t` timezone-aware."""
    midnight = t.astimezone(LOCAL_TZ).replace(hour=0, minute=0, second=0, microsecond=0)
    return midnight.astimezone(t.tzinfo)


def message_key(cell_id: str, interval_start: datetime) -> str:
    """Kafka key `cell_id|interval_start` (UTC, ISO 8601): one key per cell and interval."""
    return f"{cell_id}|{interval_start.astimezone(UTC).strftime('%Y-%m-%dT%H:%M:%SZ')}"


def add_real_kpis(frame: pl.DataFrame) -> pl.DataFrame:
    """Add each real KPI as the sum of its Milan fields (mapping from `kpis.yaml`)."""
    real = [k for k in load_domain().kpis.values() if k.source is KpiSource.REAL]
    return frame.with_columns(
        pl.sum_horizontal(*[pl.col(f) for f in k.milan_fields]).alias(k.name) for k in real
    )


def check_against_domain() -> None:
    """Fail loudly if the schema and the domain model disagree on field names."""
    if frozenset(TRAFFIC_FIELDS) != MILAN_FIELDS:
        raise ValueError("TRAFFIC_FIELDS differ from the Milan fields in the domain model")
    modeled = {k.name for k in load_domain().kpis.values() if k.source is KpiSource.MODELED}
    if frozenset(MODELED_FIELDS) != modeled:
        raise ValueError(f"MODELED_FIELDS differ from the modeled KPIs in kpis.yaml: {modeled}")
    for f in (*TRAFFIC_FIELDS, *MODELED_FIELDS):
        if f not in TelemetryMessage.model_fields:
            raise ValueError(f"TelemetryMessage lacks field {f!r}")


def finite_or_none(v: object) -> object:
    """JSON-safe copy of a value for the dead-letter topic (NaN/inf become strings)."""
    if isinstance(v, float) and not math.isfinite(v):
        return str(v)
    if isinstance(v, datetime):
        return v.isoformat()
    return v
