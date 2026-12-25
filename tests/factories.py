"""Hand-written telemetry messages for tests (never Milan data). One place to build them."""

from __future__ import annotations

from collections.abc import Iterable
from datetime import UTC, date, datetime, timedelta
from pathlib import Path

import numpy as np
import polars as pl

from common import alarms, telemetry
from common.alarms import AlarmMessage
from common.domain import load_domain
from common.telemetry import TelemetryMessage
from evaluation import detect_check, metrics
from models import detectors
from producer import topology
from streaming import features, scoring

T0 = datetime(2013, 11, 5, tzinfo=UTC)  # a training day, on the 10-minute grid


def telemetry_message(
    *, run: str = "run-1", cell: int = 1, minutes: int = 0, traffic: float = 1.0
) -> TelemetryMessage:
    """A valid message for `CELL-1-<cell>` at T0 + `minutes`, every traffic field = `traffic`.
    Variants: `.model_copy(update=...)`."""
    return TelemetryMessage(
        replay_run_id=run,
        cell_id=f"CELL-1-{cell}",
        site_id="SITE-1",
        square_id=cell,
        interval_start=T0 + timedelta(minutes=minutes),
        **dict.fromkeys(telemetry.TRAFFIC_FIELDS, traffic),
        data_gap=False,
        load_ratio=0.3,
        latency_ms=25.0 + cell,
        drop_rate=0.002,
    )


def message_grid(run: str, n_cells: int, n_intervals: int) -> list[TelemetryMessage]:
    """`n_cells` x `n_intervals` messages in replay order (interval_start, cell_id); traffic
    differs per cell and interval, so a changed value changes a digest."""
    msgs = [
        telemetry_message(run=run, cell=c, minutes=10 * i, traffic=c + i / 7)
        for i in range(n_intervals)
        for c in range(1, n_cells + 1)
    ]
    return sorted(msgs, key=lambda m: (m.interval_start, m.cell_id))


def telemetry_frame(
    n_cells: int = 1, n_intervals: int = 12, *, gaps: Iterable[int] = (), drop: Iterable[int] = ()
) -> pl.DataFrame:
    """`message_grid` as rows shaped like `producer.replay.telemetry_for` output (no run ID).
    `gaps`: interval indexes flagged as data gaps (modeled KPIs null, like the replay);
    `drop`: interval indexes removed entirely (no row at all)."""
    frame = pl.DataFrame(
        [
            m.model_dump(exclude={"schema_version", "replay_run_id"})
            for m in message_grid("r", n_cells, n_intervals)
        ]
    ).with_columns((pl.col("interval_start").rank("dense") - 1).alias("_i"))
    gap = pl.col("_i").is_in(list(gaps))
    return (
        frame.with_columns(
            gap.alias("data_gap"),
            *[
                pl.when(gap).then(None).otherwise(pl.col(c)).alias(c)
                for c in telemetry.MODELED_FIELDS
            ],
        )
        .filter(~pl.col("_i").is_in(list(drop)))
        .drop("_i")
    )


def flat_baseline(cells: Iterable[str], mean: float = 1.0, std: float = 0.5) -> features.Reference:
    """Every (weekday, hour) bucket for `cells`, each KPI judged against the clock with the
    same mean and std (on its detection scale); a one-bin load curve with that mean and std."""
    buckets = [(c, wd, h) for c in cells for wd in range(1, 8) for h in range(24)]
    frame = pl.DataFrame(
        buckets,
        schema=list(features.BUCKET),
        orient="row",
        schema_overrides={"weekday": pl.Int8, "hour": pl.Int8},
    )
    kpis = features.clock_kpis(features.load_config())
    seasonal = frame.with_columns(
        *[pl.lit(mean).alias(f"{k.name}_mean") for k in kpis],
        *[pl.lit(std).alias(f"{k.name}_std") for k in kpis],
    )
    curve = pl.DataFrame({"upper": [float("inf")], "mean": [mean], "std": [std]})
    return features.Reference(seasonal, curve)


PARTITIONS = 6  # `telemetry.raw`'s (infra/kafka/create-topics.sh)


def noisy_rows(n_intervals: int, *, gaps: tuple[int, ...] = ()) -> pl.DataFrame:
    """`telemetry_frame` with seeded multiplicative noise on traffic and load, so z-scores,
    windows, and level offsets all move; moved to start at a local midnight (Europe/Rome,
    2013-11-05), like a replay; `partition`: the Kafka partition each row came from (interval
    `i` in partition `i % PARTITIONS`, as the stream's input has it)."""
    rows = telemetry_frame(1, n_intervals, gaps=gaps)
    noise = np.random.default_rng(3).lognormal(0.0, 0.4, rows.height)
    noisy = ("sms_in", "internet", "call_in", "load_ratio")
    to_midnight = telemetry.local_day_start(T0) - T0
    return rows.with_columns(
        *[(pl.col(c) * pl.lit(noise)).alias(c) for c in noisy],
        pl.col("interval_start") + to_midnight,
        (pl.int_range(pl.len()) % PARTITIONS).cast(pl.Int32).alias("partition"),
    )


def zscore_scorer(threshold: float = 3.0) -> scoring.Scorer:
    """A streaming scorer with the z-score detector (nothing to fit) against `flat_baseline`
    for `CELL-1-1`."""
    dcfg = detectors.load_config()
    spec = features.Spec(features.load_config(), flat_baseline(["CELL-1-1"]))
    return scoring.Scorer(
        detectors.build("zscore", dcfg), threshold, dcfg.alarm, spec, "detector/7"
    )


REPO = Path(__file__).resolve().parents[1]
DB_DIR = REPO / "infra" / "db"  # schema files (001_init.sql, migrations)


def _node(node_id: str, level: int, parent: str | None) -> topology.Node:
    node_type = load_domain().topology_types()[level].name
    return topology.Node(node_id, node_type, parent, 45.46, 9.19)


# A small SYNTHETIC topology: AGG-1 -> SITE-1 (CELL-1-1, CELL-1-2), SITE-2 (CELL-2-1);
# AGG-2 -> SITE-3 (CELL-3-1); both under CORE-1.
INDEX = topology.Index(
    [
        _node("CORE-1", 0, None),
        _node("AGG-1", 1, "CORE-1"),
        _node("AGG-2", 1, "CORE-1"),
        _node("SITE-1", 2, "AGG-1"),
        _node("SITE-2", 2, "AGG-1"),
        _node("SITE-3", 2, "AGG-2"),
        _node("CELL-1-1", 3, "SITE-1"),
        _node("CELL-1-2", 3, "SITE-1"),
        _node("CELL-2-1", 3, "SITE-2"),
        _node("CELL-3-1", 3, "SITE-3"),
    ]
)

# Milestone 10: transport links over INDEX's shape (also `tests/producer/conftest.py`'s): main
# uplinks LNK-1..3, SITE-2's backup to AGG-2 (LNK-4), the AGG-1 -- AGG-2 ring link (LNK-5), and
# both nodes' core uplinks (LNK-6, 7).
MESH_LINKS = (
    topology.Link("LNK-1", "main", "SITE-1", "AGG-1"),
    topology.Link("LNK-2", "main", "SITE-2", "AGG-1"),
    topology.Link("LNK-3", "main", "SITE-3", "AGG-2"),
    topology.Link("LNK-4", "backup", "SITE-2", "AGG-2"),
    topology.Link("LNK-5", "ring", "AGG-1", "AGG-2"),
    topology.Link("LNK-6", "core_uplink", "AGG-1", "CORE-1"),
    topology.Link("LNK-7", "core_uplink", "AGG-2", "CORE-1"),
)

# What a ground-truth sidecar records the schedule was made from (`injector.made_from`).
SOURCES = {"topology_links_sha256": "a" * 64, "transport_calibration_sha256": "b" * 64}

ALARM_AT = datetime(2013, 12, 2, 8, 30, tzinfo=UTC)  # a validation-day interval


def alarm_message(
    *, run: str = "run-1", at: datetime = ALARM_AT, score: float = 3.25, **update: object
) -> AlarmMessage:
    """A valid alarm, by default on `CELL-1-1` (in `INDEX`) raised by `detector/1`. `update`
    replaces any other field as given; unless it sets them, `site_id` is the cell's site in
    `INDEX` and `alarm_id` is derived from run, cell, `at` and detector version."""
    fields: dict[str, object] = {
        "replay_run_id": run,
        "cell_id": "CELL-1-1",
        "interval_start": at,
        "score": score,
        "kpis": ("traffic_internet", "load_ratio"),
        "detector_version": "detector/1",
    } | update
    cell = str(fields["cell_id"])
    # A cell outside INDEX (an invalid-ID test) keeps the default cell's site.
    fields.setdefault("site_id", INDEX.cell_sites().get(cell, "SITE-1"))
    if "alarm_id" not in fields:
        when = fields["interval_start"]
        assert isinstance(when, datetime)
        fields["alarm_id"] = alarms.alarm_id(
            str(fields["replay_run_id"]), cell, when, str(fields["detector_version"])
        )
    return AlarmMessage.model_validate(fields)


def alarm_frame(*messages: AlarmMessage) -> pl.DataFrame:
    """Alarm messages as a frame of `streaming.scoring.NO_ALARMS` columns and types."""
    rows = [m.model_dump(exclude={"schema_version"}) for m in messages]
    return pl.DataFrame(rows, schema=scoring.NO_ALARMS.schema)


CHECK_DAY = date(2013, 12, 3)  # a validation day
CHECK_RESULT = metrics.Result(  # 4 faults (1 all gaps), 2 caught; 3 incidents, 1 false
    days=(CHECK_DAY,),
    overall=metrics.Summary(4, 1, 2, metrics.Median(1, 0, None)),
    by_type={},
    incidents=3,
    false_incidents=1,
    outcomes=(),
)


def check_report(differences: list[str]) -> detect_check.Report:
    """A parity-check report of `CHECK_DAY` (MATCH when `differences` is empty)."""
    return detect_check.Report(
        CHECK_DAY,
        "detect-check-x",
        2,
        2,
        differences,
        result=CHECK_RESULT,
        detector_version="detector/1",
    )
