"""False incidents on training weeks the detector never saw (milestone 16, rank 1).

    python -m evaluation.left_out [--data-dir data]
    make left-out

Every fault schedule shares the same 14 validation days, so its false incidents are the same few
events again and again. Here each training week is scored **without faults** by a detector fitted
on the other three: the seasonal baseline, the load curve and the champion's autoencoder (its
parameters; its threshold where the same share of its fitting rows is above it as for the
champion); the champion's rule members have nothing to fit and stay as they are. The alarms are
correlated like any others, and as nothing was injected, every incident is false.

- **Distinct event:** false incidents that share a cell and open within an hour of each other.
- **Interval:** 95%, resampling whole days, so it covers traffic and not only faults.
- **Control:** a baseline fitted on three weeks is noisier than the champion's. The refitted
  detectors and the champion are therefore also scored on the validation days, without faults.

The limits (`LIMITS`) were fixed before measuring (specs/00-overview.md, Milestone 16). Training
and validation days only (Rule 7); topology SYNTHETIC, load and latency MODELED. Markdown to
stdout and, with the events, to MLflow (`detector-evaluation`).
"""

from __future__ import annotations

import argparse
import logging
import sys
from collections import Counter
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import date, datetime, timedelta
from pathlib import Path

import mlflow
import numpy as np
import polars as pl

from common import alarms, splits, telemetry
from correlation import evidence
from correlation.config import correlator_version, load_settings
from correlation.pipeline import correlate
from correlation.rank import Inputs
from evaluation import correlation_report, many_schedules, validation_report
from models import cli, detectors, ensemble, tracking, tune
from producer import data_prep, topology
from streaming import baseline, features, offline

log = logging.getLogger("evaluation.left_out")

WEEK = 7  # days
NEAR = timedelta(hours=1)
RESAMPLES, SEED = 10_000, 7
SHOWN = 4  # cells named per event in the report


@dataclass(frozen=True)
class FalseIncident:
    cells: frozenset[str]
    opened_at: datetime
    day: date  # local
    kpis: frozenset[str]  # every KPI its alarms name
    alarms: int
    peak_score: float


@dataclass(frozen=True)
class Limits:
    min_events: int = 20  # Milestone 12's minimum for a learned "no fault" answer
    min_days: int = 7
    max_cell_share: float = 0.25  # events on one cell / all events
    max_control_ratio: float = 2.0  # events, refitted detectors (mean) / champion


LIMITS = Limits()


def events(found: Sequence[FalseIncident]) -> list[list[FalseIncident]]:
    """`found` as distinct events (module docstring), linked through each other, by start."""
    out: list[list[FalseIncident]] = []
    for i in sorted(found, key=lambda f: f.opened_at):
        linked = [
            e
            for e in out
            if any(i.cells & o.cells and i.opened_at - o.opened_at <= NEAR for o in e)
        ]
        out = [e for e in out if e not in linked]
        out.append([*(o for e in linked for o in e), i])
    return out


def day_interval(per_day: Sequence[int]) -> tuple[float, float]:
    """95% interval of the mean of `per_day`, resampling whole days."""
    counts = np.asarray(per_day)
    rng = np.random.default_rng(SEED)
    means = counts[rng.integers(0, len(counts), (RESAMPLES, len(counts)))].mean(axis=1)
    return many_schedules.interval(means)


def top_cell_share(found: Sequence[Sequence[FalseIncident]]) -> tuple[str, float]:
    """The cell in the most events, and its share of them."""
    cells = Counter(c for e in found for c in frozenset().union(*(i.cells for i in e)))
    cell, n = max(cells.items(), key=lambda kv: (kv[1], kv[0]))
    return cell, n / len(found)


def failures(left_out: Sequence[FalseIncident], control_ratio: float) -> list[str]:
    """The stop conditions `left_out`'s incidents meet; none: rank 2 may be tested."""
    found = events(left_out)
    days = {e[0].day for e in found}
    out = []
    if len(found) < LIMITS.min_events:
        out.append(f"{len(found)} distinct events < {LIMITS.min_events}")
    if len(days) < LIMITS.min_days:
        out.append(f"{len(days)} days < {LIMITS.min_days}")
    if found and top_cell_share(found)[1] > LIMITS.max_cell_share:
        cell, share = top_cell_share(found)
        out.append(f"{cell} in {share:.0%} of the events > {LIMITS.max_cell_share:.0%}")
    if control_ratio > LIMITS.max_control_ratio:
        out.append(f"control ratio {control_ratio:.2f} > {LIMITS.max_control_ratio}")
    return out


# Found after the verdict of 2026-12-31 (evals/results-log.md), which stands as registered.
SHARE_0 = (
    "**Caution:** no fitting row of the champion reaches its threshold, so each refit's is its "
    "own highest row, much lower. The counts and the control ratio are too high."
)


def refit(
    champion: detectors.Union, share: float, fitting: pl.DataFrame
) -> tuple[tracking.Tuned, float]:
    """The champion's union refitted on the feature rows `fitting`, and the autoencoder's
    threshold there: where `share` of the rows is above it. At `share` 0 that is the highest
    fitting row, far under a champion's threshold that no row of its own reaches: see
    `SHARE_0`."""
    (auto, _), *rules = champion.members
    params = auto.p.model_dump()
    fresh = detectors.build(auto.name, detectors.load_config(), params).fit(fitting)
    threshold = tune.share_threshold(fresh.score(fitting), share)
    return ensemble.union([(fresh, threshold), *rules]), threshold


def false_incidents(
    tuned: tracking.Tuned,
    rows: pl.DataFrame,
    days: list[date],
    reference: features.Reference,
    index: topology.Index,
) -> list[FalseIncident]:
    """The incidents `tuned` raises on the fault-free telemetry `rows`, on `days` only."""
    found = tune.tuned_alarms(tuned, offline.features_of(rows, days, reference))[1]
    messages = correlation_report.messages(found, run="left-out", detector="detector/left-out")
    inputs = Inputs(
        index=index,
        evidence=evidence.frame(rows, reference, features.load_config()),
        changes=(),
        settings=load_settings(),
        power=(),
    )
    by_id = {m.alarm_id: m for m in messages}
    out = []
    for c in correlate(messages, inputs, until=correlation_report.last_interval(days)):
        own = [by_id[a] for a in c.incident.alarm_ids]
        opened = c.incident.opened_at
        out.append(
            FalseIncident(
                cells=frozenset(c.incident.affected_cells),
                opened_at=opened,
                day=opened.astimezone(telemetry.LOCAL_TZ).date(),
                kpis=frozenset(k for m in own for k in m.kpis),
                alarms=len(own),
                peak_score=max(m.score for m in own),
            )
        )
    return out


@dataclass(frozen=True)
class Measured:
    train_days: list[date]
    validation_days: list[date]
    share: float  # of the champion's fitting rows above its autoencoder threshold
    left_out: list[list[FalseIncident]]  # per training week, by the detector that never saw it
    control: list[list[FalseIncident]]  # the same detectors on the validation days
    champion: list[FalseIncident]  # the champion on the validation days
    version: str

    @property
    def unseen(self) -> list[FalseIncident]:
        return [i for week in self.left_out for i in week]

    @property
    def control_ratio(self) -> float:
        refitted = float(np.mean([len(events(c)) for c in self.control]))
        return refitted / len(events(self.champion)) if self.champion else float("inf")


def measure(data_dir: Path) -> Measured:
    """Raises ValueError unless the champion is a union led by the autoencoder."""
    train = list(data_prep.require_processed_days(data_dir, splits.Split.TRAIN))
    validation = list(data_prep.require_processed_days(data_dir, splits.Split.VALIDATION))
    rows = offline.telemetry_with_history(data_dir, train).rows
    held = offline.telemetry_with_history(data_dir, validation).rows
    index = topology.load_index(data_dir / "processed")
    local_day = features.LOCAL_TIME.dt.date()
    left_out, control = [], []
    with validation_report.loaded_champion() as loaded:
        union = loaded.package.tuned.detector
        reference = baseline.load(data_dir)
        validation_report.require_packaged_with(loaded, reference)
        if not isinstance(union, detectors.Union):
            raise ValueError(f"{alarms.model_version(tracking.MODEL, loaded.version)}: no union")
        auto, threshold = union.members[0]
        scores = auto.score(offline.features_of(rows, train, reference))["score"].drop_nulls()
        share = scores.filter(scores >= threshold).len() / scores.len()
        champion = false_incidents(loaded.package.tuned, held, validation, reference, index)
        for start in range(0, len(train), WEEK):
            week = train[start : start + WEEK]
            others = [d for d in train if d not in week]
            ref = baseline.fit(rows.filter(local_day.is_in(others)), features.load_config())
            tuned, at = refit(union, share, offline.features_of(rows, others, ref))
            left_out.append(false_incidents(tuned, rows, week, ref, index))
            control.append(false_incidents(tuned, held, validation, ref, index))
            log.info(
                "week of %s: autoencoder threshold %.2f (champion %.2f), %d false incidents, "
                "%d on the validation days",
                *(week[0], at, threshold, len(left_out[-1]), len(control[-1])),
            )
    return Measured(train, validation, share, left_out, control, champion, loaded.version)


def _rate_row(name: str, found: Sequence[FalseIncident], days: Sequence[date]) -> str:
    distinct = events(found)
    by_day = Counter(i.day for i in found)
    low, high = day_interval([by_day[d] for d in days])
    return (
        f"| {name} | {len(days)} | {len(found)} | {len(found) / len(days):.2f} "
        f"[{low:.2f}, {high:.2f}] | {len(distinct)} | {len({e[0].day for e in distinct})} |"
    )


def render(m: Measured) -> str:
    unseen = m.unseen
    lines = [
        "# False incidents on days the detector was not fitted on",
        "",
        f"Fault-free telemetry; topology SYNTHETIC, load and latency MODELED. `detector` "
        f"v{m.version}, {correlator_version(load_settings())}. Autoencoder alarm share on its "
        f"fitting rows: {m.share:.2e}. Code {tracking.code_version()}.",
        "",
        "| Scored | Days | False incidents | Per day [95%, days resampled] | Distinct events "
        "| Days with one |",
        "|---|---:|---:|---|---:|---:|",
        _rate_row("**Training weeks, each left out of its detector's fit**", unseen, m.train_days),
        *(
            _rate_row(f"week of {m.train_days[i * WEEK]}", w, m.train_days[i * WEEK :][:WEEK])
            for i, w in enumerate(m.left_out)
        ),
        _rate_row("Validation days, champion", m.champion, m.validation_days),
        *(
            _rate_row(f"Validation days, fitted without week {i + 1}", c, m.validation_days)
            for i, c in enumerate(m.control)
        ),
        "",
        f"Control ratio (distinct events, refitted / champion): {m.control_ratio:.2f}.",
        "",
        "| Event | Cells | Incidents | Alarms | KPIs |",
        "|---|---|---:|---:|---|",
    ]
    for e in events(unseen):
        cells = sorted(frozenset().union(*(i.cells for i in e)))
        kpis = sorted(frozenset().union(*(i.kpis for i in e)))
        lines.append(
            f"| {e[0].opened_at:%Y-%m-%d %H:%M} UTC | {', '.join(cells[:SHOWN])}"
            f"{f' (+{len(cells) - SHOWN})' if len(cells) > SHOWN else ''} | {len(e)} "
            f"| {sum(i.alarms for i in e)} | {', '.join(kpis)} |"
        )
    stops = failures(unseen, m.control_ratio)
    verdict = "**Stop:** " + "; ".join(stops) if stops else "**Passed:** rank 2 may be tested."
    return "\n".join([*lines, "", *([] if m.share else [SHARE_0, ""]), verdict, ""])


def _events_csv(m: Measured) -> str:
    rows = [
        {
            "scored": name,
            "opened_at": i.opened_at.isoformat(),
            "cells": " ".join(sorted(i.cells)),
            "kpis": " ".join(sorted(i.kpis)),
            "alarms": i.alarms,
            "peak_score": i.peak_score,
        }
        for name, found in (
            *((f"left-out-{n}", w) for n, w in enumerate(m.left_out)),
            *((f"control-{n}", c) for n, c in enumerate(m.control)),
            ("champion", m.champion),
        )
        for i in found
    ]
    return pl.DataFrame(rows).write_csv()


def run(data_dir: Path) -> str:
    """Measure, log one MLflow run; returns the report. Raises as `measure`."""
    m = measure(data_dir)
    md = render(m)
    snapshot = data_prep.snapshot(data_dir, [*m.train_days, *m.validation_days])
    with tracking.start_run(tune.EXPERIMENT, run_name="left-out-weeks"):
        mlflow.set_tags(
            {
                **tracking.validation_tags(snapshot),
                "synthetic_faults": "no",
                "role": "left-out-weeks",
                "split": f"{splits.Split.TRAIN}+{splits.Split.VALIDATION}",
                "champion_version": m.version,
                "correlator_version": correlator_version(load_settings()),
            }
        )
        mlflow.log_metrics(
            {
                "false_incidents_per_day": len(m.unseen) / len(m.train_days),
                "distinct_events": len(events(m.unseen)),
                "control_ratio": m.control_ratio,
            }
        )
        mlflow.log_text(md, "report.md")
        mlflow.log_text(_events_csv(m), "false_incidents.csv")
    return md


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawTextHelpFormatter)
    ap.add_argument("--data-dir", type=Path, default=Path("data"))
    args = ap.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
    try:
        sys.stdout.write(run(args.data_dir))
    except cli.RUN_ERRORS as exc:
        log.error("%s", exc)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
