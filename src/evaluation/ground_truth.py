"""The ground-truth fault log: its only reader (Rule 6; tests/test_import_boundaries.py).

`make inject` writes one SYNTHETIC schedule per split to
`data/processed/ground_truth/<split>-<seed>.parquet` with a `.meta.json` sidecar holding its
fingerprint. Detectors, the correlator, the classifier, and the agent never see it; they get
scores from `evaluation.metrics` as numbers. Inside `injector.holdout()` the validation weeks
read the hold-out schedule (milestones 11 and 12, each its own). A schedule that has no file
(`injector.validation_seed`, milestone 13) is built in memory (`built`).
"""

from __future__ import annotations

import json
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass, fields
from datetime import datetime
from pathlib import Path
from typing import Any

import polars as pl

from common import splits
from correlation.rank import Candidate
from producer import injector, topology

SCHEDULE_TAG = "validation_schedule"  # MLflow: which validation schedule a report read


# The columns a schedule from before milestone 10 lacks: no link could fail, no impact was kept.
_BEFORE_M10 = {"impact": str(injector.Impact.NONE), "second_root": None}

HOLDOUT_HELP = "the hold-out validation schedule (read twice only: baseline and judgment)"


def schedule_name() -> str:
    """`holdout` inside `injector.holdout()`, else `tuning`: tagged on every report run."""
    return "holdout" if injector.holdout_selected() else "tuning"


@dataclass(frozen=True)
class Fault:
    """One SYNTHETIC injected fault: its type, the cells it affects, its window, and the
    topology node it was injected at (what root ranking is graded against)."""

    fault_id: str
    fault_type: str
    cells: tuple[str, ...]
    onset: datetime
    end: datetime  # exclusive
    root_node: str
    root_level: str  # the root node's topology entity type
    impact: injector.Impact  # milestone 10: what the fault did (isolated, degraded, none)
    second_root: str | None  # a compound fault's second link (milestone 10)
    ramp: int = 1  # intervals to full effect (milestone 11: the delay bar counts from there)

    @property
    def ramp_up(self) -> int:
        """Intervals from onset to the one the fault reaches its whole effect (ramp 1: 0)."""
        return self.ramp - 1

    @property
    def failed(self) -> frozenset[str]:
        """What failed: the root node or link, and a compound fault's second link."""
        return frozenset({self.root_node} | ({self.second_root} if self.second_root else set()))

    def rank_in(self, candidates: Sequence[Candidate]) -> int | None:
        """The 1-based position of the candidate naming exactly what failed (a compound fault:
        both links, as one pair), or None. Strict: a twin with the same footprint is wrong."""
        return next(
            (i for i, c in enumerate(candidates, 1) if frozenset(c.failed) == self.failed), None
        )


@dataclass(frozen=True)
class GroundTruth:
    faults: tuple[Fault, ...]
    fingerprint: str  # of the schedule that `make inject` wrote (injector.fingerprint)


def _path(data_dir: Path, split: splits.Split) -> Path:
    """The split's ground-truth file. FileNotFoundError if `make inject` has not run."""
    path = injector.ground_truth_path(data_dir / "processed", split, injector.load_config())
    for needed in (path, path.with_suffix(".meta.json")):
        if not needed.exists():
            raise FileNotFoundError(f'{needed} missing: run `make inject ARGS="--split {split}"`')
    return path


def fingerprint(data_dir: Path, split: splits.Split) -> str:
    """The fingerprint of the split's schedule, without reading its faults (`read`)."""
    meta = _path(data_dir, split).with_suffix(".meta.json")
    return str(json.loads(meta.read_text(encoding="utf-8"))["fingerprint"])


def tuning_fingerprint(data_dir: Path) -> str:
    """The tuning validation schedule's fingerprint, also inside `injector.holdout()`: what
    models were gated on."""
    with injector.holdout(False):
        return fingerprint(data_dir, splits.Split.VALIDATION)


def made_from(data_dir: Path, split: splits.Split) -> dict[str, str]:
    """The hashes of the files the split's schedule was made from (`injector.made_from`):
    what every M10 report records next to the schedule's fingerprint."""
    meta = _path(data_dir, split).with_suffix(".meta.json")
    sources: dict[str, str] = json.loads(meta.read_text(encoding="utf-8"))["made_from"]
    return sources


def read(data_dir: Path, split: splits.Split) -> GroundTruth:
    """The split's faults, sorted by onset. FileNotFoundError if `make inject` has not run."""
    return _load(_path(data_dir, split))


def _load(path: Path, *, defaults: Mapping[str, str | None] | None = None) -> GroundTruth:
    """A schedule file. A column it lacks is an error, unless `defaults` has a value for it."""
    meta = json.loads(path.with_suffix(".meta.json").read_text(encoding="utf-8"))
    frame = pl.read_parquet(path)
    missing = {n: v for n, v in (defaults or {}).items() if n not in frame.columns}
    frame = frame.with_columns(pl.lit(v, pl.String).alias(n) for n, v in missing.items())
    rows = frame.select(f.name for f in fields(Fault)).iter_rows(named=True)
    return GroundTruth(_faults(rows), meta["fingerprint"])


def recorded(data_dir: Path, fp: str) -> GroundTruth:
    """The validation schedule with fingerprint `fp`, also one that the injector config has since
    replaced: what incidents recorded on it are graded against (`metrics.grade`). A schedule from
    before milestone 10 recorded no impact: it reads as `none`, so never score by impact here.
    LookupError if no file has it."""
    folder = data_dir / "processed" / injector.GROUND_TRUTH_DIR
    for path in sorted(folder.glob(f"{splits.Split.VALIDATION}-*.parquet")):
        meta = json.loads(path.with_suffix(".meta.json").read_text(encoding="utf-8"))
        if meta["fingerprint"] == fp:
            return _load(path, defaults=_BEFORE_M10)
    raise LookupError(f"no validation schedule {fp} under {folder}")


def _faults(rows: Iterable[Mapping[str, Any]]) -> tuple[Fault, ...]:
    """Rows named by `Fault`'s fields, as `make inject` writes them, sorted by onset."""
    faults = (
        Fault(**{**r, "cells": tuple(r["cells"]), "impact": injector.Impact(r["impact"])})
        for r in rows
    )
    return tuple(sorted(faults, key=lambda f: (f.onset, f.fault_id)))


def built(data_dir: Path, split: splits.Split) -> GroundTruth:
    """The split's schedule built from the current injector config, no file read or written:
    equal to `read` for a schedule that has a file. Never the test split (Rule 7)."""
    cfg = injector.load_config()
    index = topology.load_index(data_dir / "processed")
    loads = injector.split_loads(data_dir, split, index, cfg, final_eval=False)
    whole = injector.schedule(split, index, cfg, loads=loads)
    names = [f.name for f in fields(Fault)]
    rows = ({n: getattr(f, n) for n in names} for f in whole)
    return GroundTruth(_faults(rows), injector.fingerprint(whole))
