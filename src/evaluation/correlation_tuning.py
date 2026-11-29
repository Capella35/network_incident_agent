"""Correlator grid search on the validation weeks (milestone 3, step 6; Rule 7).

    python -m evaluation.correlation_tuning [--data-dir data]
    make tune-correlation

The champion's validation alarms and the evidence are prepared once
(`correlation_report.prepare`); then every grid point of `correlation_tuning.yaml` (window,
settle, signature weight; the rest from `correlation.yaml`) is correlated and graded, in grid
order, until the point or time budget runs out (guardrail R4). Objective (`objective`): a root
#1 rate, per multi-cell incident (the plan's) or per multi-cell fault (every incident matching it
ranks the root #1; splitting a fault cannot raise it), among points with at most `tune.yaml`'s
false incidents per day; ties go to the lower split rate, then the smaller window and settle (the
simpler grouping). The table
of every point, with merges and splits, goes to one MLflow run in `detector-evaluation` (role
`correlation-tuning`). Nothing is written to `correlation.yaml`: the chosen point is committed
by hand with its reason. SYNTHETIC faults; validation days only, so the numbers are optimistic.
"""

from __future__ import annotations

import argparse
import itertools
import logging
import sys
import time
from collections.abc import Callable
from dataclasses import dataclass
from functools import cache
from importlib.resources import files
from pathlib import Path
from typing import Literal

import mlflow
from pydantic import NonNegativeFloat, PositiveInt

from common import process
from common.domain.loader import FrozenModel, read_config
from correlation.config import Settings, correlator_version
from evaluation import correlation_report as cr
from evaluation import report
from models import cli, detectors, tracking, tune

log = logging.getLogger("evaluation.correlation_tuning")

ROLE = "correlation-tuning"


class Budget(FrozenModel):
    max_points: PositiveInt
    timeout_s: PositiveInt


class Grid(FrozenModel):
    budget: Budget
    objective: Literal["root_first_rate", "fault_root_first_rate"]  # a `Counts.rates` key
    window: list[PositiveInt]
    settle: list[PositiveInt]
    signature_weight: list[NonNegativeFloat]


@cache
def load_grid() -> Grid:
    return read_config(Grid, files("evaluation").joinpath("correlation_tuning.yaml"))


def points(grid: Grid, base: Settings) -> list[Settings]:
    """Every valid grid point (settle >= window), in grid order, on top of `base`, each
    validated as a `Settings` (a weight the settings refuse fails here, not in the ranking)."""
    out = []
    for window, settle, weight in itertools.product(
        grid.window, grid.settle, grid.signature_weight
    ):
        if settle >= window:
            raw = base.model_dump()
            raw.update(window=window, settle=settle)
            raw["weights"]["signature"] = weight
            out.append(Settings.model_validate(raw))
    return out


@dataclass(frozen=True)
class Point:
    settings: Settings
    result: cr.CorrelationResult

    def feasible(self, max_false_per_day: float) -> bool:
        return self.result.false_per_day <= max_false_per_day


def search(
    p: cr.Prepared,
    candidates: list[Settings],
    budget: Budget,
    *,
    clock: Callable[[], float] = time.monotonic,
) -> list[Point]:
    """Grade `candidates` in order until `budget` (points or seconds, checked before each
    point) runs out."""
    if len(candidates) > budget.max_points:
        log.warning("point budget: %d of %d grid points", budget.max_points, len(candidates))
    tried = candidates[: budget.max_points]
    start = clock()
    out: list[Point] = []
    for settings in tried:
        if clock() - start > budget.timeout_s:
            log.warning("time budget reached after %d of %d points", len(out), len(tried))
            break
        out.append(Point(settings, cr.correlated_with(p, settings)))
    return out


def best(grid_points: list[Point], max_false_per_day: float, objective: str) -> Point | None:
    """The feasible point with the highest `objective` rate (`Counts.rates`), then the lowest
    split rate, then the smallest window and settle; None if no feasible point has it."""
    rated = [
        pt
        for pt in grid_points
        if pt.feasible(max_false_per_day) and pt.result.overall.rates()[objective] is not None
    ]
    return min(
        rated,
        key=lambda pt: (
            -(pt.result.overall.rates()[objective] or 0.0),
            _or_worst(pt.result.overall.rates()["split_rate"]),
            pt.settings.window,
            pt.settings.settle,
        ),
        default=None,
    )


def _or_worst(split_rate: float | None) -> float:
    # No matched fault: no evidence of few splits, so it never wins a tie on them.
    return float("inf") if split_rate is None else split_rate


def render(grid_points: list[Point], chosen: Point | None, max_false_per_day: float) -> str:
    """The grid as Markdown, one row per point tried; the chosen one marked."""
    lines = [
        "| Window | Settle | Signature weight | Incidents | False / day | Multi-cell | Root #1 "
        "| Root #1-2 | Merges | Splits | Faults root #1 | Feasible | Chosen |",
        "|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---|---|",
    ]
    for pt in grid_points:
        s, r = pt.settings, pt.result
        rates = r.overall.rates()
        lines.append(
            f"| {s.window} | {s.settle} | {s.weights.signature:g} | {r.incidents} "
            f"| {r.false_per_day:.2f} | {r.overall.multi_cell} "
            f"| {report.pct(rates['root_first_rate'])} | {report.pct(rates['root_top2_rate'])} "
            f"| {report.pct(rates['merge_rate'])} | {report.pct(rates['split_rate'])} "
            f"| {report.pct(rates['fault_root_first_rate'])} "
            f"| {'yes' if pt.feasible(max_false_per_day) else 'no'} "
            f"| {'**yes**' if pt is chosen else ''} |"
        )
    return "\n".join(lines) + "\n"


def run(data_dir: Path) -> str:
    """Prepare once, search the grid, log one MLflow run; returns the report. Raises ValueError
    as `correlation_report.prepare`."""
    grid = load_grid()
    max_false = tune.load_config().max_false_incidents_per_day
    p = cr.prepare(data_dir)
    base = p.inputs.settings
    start = time.monotonic()
    grid_points = search(p, points(grid, base), grid.budget)
    seconds = time.monotonic() - start
    chosen = best(grid_points, max_false, grid.objective)
    verdict = (
        "no feasible point"
        if chosen is None
        else f"chosen: window {chosen.settings.window}, settle {chosen.settings.settle}, "
        f"signature weight {chosen.settings.weights.signature:g} "
        f"({correlator_version(chosen.settings)})"
    )
    md = "\n".join(
        [
            "# Milestone 3 correlator tuning (validation)",
            "",
            *(f"- {k}: {v}" for k, v in cr.provenance(p).items()),
            f"- Grid: {len(grid_points)} points tried in {seconds:.0f} s, objective "
            f"`{grid.objective}`, cap {max_false:g} false incidents/day; {verdict}",
            "",
            render(grid_points, chosen, max_false),
        ]
    )
    peak = process.check_budget(ROLE, detectors.load_config().memory_budget_mib)
    with tracking.start_run(report.EXPERIMENT, run_name=ROLE):
        mlflow.set_tags(cr.run_tags(p, ROLE))
        mlflow.log_param("grid", grid.model_dump_json())
        if chosen is not None:
            mlflow.log_param("chosen", chosen.settings.model_dump_json())
            mlflow.log_metrics(
                {f"chosen.{k}": v for k, v in cr.mlflow_metrics(chosen.result).items()}
            )
        mlflow.log_metrics(
            {
                "points": float(len(grid_points)),
                "seconds": seconds,
                "peak_rss_mib": peak,
            }
        )
        mlflow.log_text(md, "grid.md")
    return md


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawTextHelpFormatter)
    ap.add_argument("--data-dir", type=Path, default=Path("data"))
    args = ap.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
    try:
        md = run(args.data_dir)
    except cli.RUN_ERRORS as exc:
        log.error("%s", exc)
        return 1
    sys.stdout.write(md)
    return 0


if __name__ == "__main__":
    sys.exit(main())
