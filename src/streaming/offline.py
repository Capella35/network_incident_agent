"""Features for a run of days, offline (milestone 2): the one path for detector training,
scoring, and tuning, so they all see the same rows and the same history.

The level-adjusted features need `level.days` of history before the first day. History days in
the same split as `days` come with the same injection as `days`; history from an earlier split
comes clean (e.g. the last training week before validation week 1). Faults are never returned:
only their count (Rule 6).
"""

from __future__ import annotations

import itertools
from dataclasses import dataclass
from datetime import date, timedelta
from pathlib import Path

import polars as pl

from common import splits
from common.changes import ChangeEvent
from common.power import PowerEvent
from common.reports import FieldReport
from producer import data_prep, replay
from streaming import baseline, features


@dataclass(frozen=True)
class OfflineFeatures:
    frame: pl.DataFrame  # features.KEYS + feature columns, only the requested days
    history_days: tuple[date, ...]  # days loaded only as history (not in `frame`)
    n_faults: int  # SYNTHETIC faults injected into the loaded days, history days included
    reference: features.Reference  # what the features were judged against (`baseline.load`)
    fault_schedule: str | None = None  # the injected schedule's fingerprint (None: clean)


def _require_consecutive(days: list[date]) -> None:
    if any((b - a).days != 1 for a, b in itertools.pairwise(days)):
        raise ValueError(f"days must be consecutive ({days[0]}..{days[-1]} has a gap)")


@dataclass(frozen=True)
class WithHistory:
    rows: pl.DataFrame  # telemetry rows of the history days, then of the requested days
    history_days: tuple[date, ...]
    n_faults: int
    # SYNTHETIC operational data of the injected days (the replay logs them).
    change_events: tuple[ChangeEvent, ...] = ()
    field_reports: tuple[FieldReport, ...] = ()
    fault_schedule: str | None = None  # the injected schedule's fingerprint (None: clean)
    power_events: tuple[PowerEvent, ...] = ()  # milestone 11


def history_days(data_dir: Path, first: date, cfg: features.Config | None = None) -> list[date]:
    """The processed days among the `level.days` (of `cfg`, default `features.yaml`) before
    `first`, in date order: the history `telemetry_with_history` loads."""
    paths = data_prep.Paths(data_dir)
    level = (cfg or features.load_config()).level.days
    return [
        d for i in range(level, 0, -1) if paths.traffic_day(d := first - timedelta(days=i)).exists()
    ]


def split_history(history: list[date], split: splits.Split | None) -> tuple[list[date], list[date]]:
    """(history days of an earlier split: loaded clean, those of `split`: loaded injected like
    the days themselves). Date order, so the first list is a prefix."""
    earlier = [d for d in history if splits.split_of(d) is not split]
    return earlier, history[len(earlier) :]


def telemetry_with_history(
    data_dir: Path,
    days: list[date],
    *,
    inject: bool = False,
    cfg: features.Config | None = None,
    final_eval: bool = False,
) -> WithHistory:
    """Telemetry for `days` plus up to `level.days` (of `cfg`, default `features.yaml`)
    processed days before them, injected as described in the module docstring. Same contract and
    errors as `features_for`."""
    _require_consecutive(days)
    split = splits.split_of(days[0])
    history = history_days(data_dir, days[0], cfg)
    earlier, same = split_history(history, split)
    loaded = replay.telemetry_for(data_dir, [*same, *days], inject=inject, final_eval=final_eval)
    parts = [replay.telemetry_for(data_dir, earlier).rows] if earlier else []
    return WithHistory(
        pl.concat([*parts, loaded.rows]),
        tuple(history),
        loaded.n_faults,
        loaded.change_events,
        loaded.field_reports,
        loaded.schedule_fingerprint,
        loaded.power_events,
    )


def features_for(
    data_dir: Path, days: list[date], *, inject: bool = False, final_eval: bool = False
) -> OfflineFeatures:
    """`days` must be consecutive and in one split (`replay.telemetry_for` checks the split
    when injecting; injected test days need `final_eval`, Rule 7). Raises FileNotFoundError /
    ValueError / `replay.ReplayError`."""
    _require_consecutive(days)
    ref = baseline.load(data_dir)  # a missing or stale baseline fails before any telemetry
    loaded = telemetry_with_history(data_dir, days, inject=inject, final_eval=final_eval)
    return OfflineFeatures(
        features_of(loaded.rows, days, ref),
        loaded.history_days,
        loaded.n_faults,
        ref,
        loaded.fault_schedule,
    )


def features_of(
    rows: pl.DataFrame,
    days: list[date],
    ref: features.Reference,
    cfg: features.Config | None = None,
) -> pl.DataFrame:
    """Features of `rows` (`telemetry_with_history(...).rows`), only `days` kept; `cfg` the
    feature config (default `features.yaml`; a packaged detector brings its own)."""
    frame = features.compute(rows, ref, cfg or features.load_config())
    return frame.filter(features.LOCAL_TIME.dt.date().is_in(days))
