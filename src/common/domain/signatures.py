"""Fault signatures: how each fault type shows in the telemetry, with default thresholds.

Kept apart from the fault types (`loader.py`) on purpose: the fault injector shares the types
but must never import this module (Rule 15; `tests/test_import_boundaries.py`), so the evals
test whether these signatures hold on injected faults instead of restating them.
"""

from __future__ import annotations

from enum import StrEnum
from functools import cache
from pathlib import Path
from typing import Any

from pydantic import Field

from common.domain.loader import (
    DEFAULT_DIR,
    DomainError,
    FrozenModel,
    load_domain_from,
    parse_named,
    read_yaml,
)


class Predicate(StrEnum):
    """The kind of check a signature is (its `predicate`), so code binds to the check, never
    to a fault name (the correlator's `correlation.rank`, M3)."""

    CELL_DOWN = "cell_down"
    SITE_CELLS_DOWN = "site_cells_down"
    SITES_UNREACHABLE = "sites_unreachable"  # milestone 10: reachability over the topology
    OVERLOAD = "overload"
    DEGRADATION_AFTER_CHANGE = "degradation_after_change"


# The thresholds each predicate reads: a signature must carry them, so a typo fails at load.
THRESHOLDS: dict[Predicate, frozenset[str]] = {
    Predicate.CELL_DOWN: frozenset({"traffic_ratio_max"}),
    Predicate.SITE_CELLS_DOWN: frozenset(
        {"cells_down_share_min", "traffic_ratio_max", "onset_spread_max_intervals"}
    ),
    Predicate.SITES_UNREACHABLE: frozenset(
        {
            "sites_down_share_min",
            "cells_down_share_min",
            "traffic_ratio_max",
            "onset_spread_max_intervals",
        }
    ),
    Predicate.OVERLOAD: frozenset({"load_ratio_min"}),
    Predicate.DEGRADATION_AFTER_CHANGE: frozenset(
        {"slope_min_intervals", "change_lead_max_intervals", "alarm_lag_max_intervals"}
    ),
}


class Signature(FrozenModel):
    fault: str
    description: str
    predicate: Predicate
    thresholds: dict[str, float] = Field(min_length=1)


def load_signatures_from(directory: Path | Any) -> dict[str, Signature]:
    """Load `fault_signatures.yaml`; every fault type with a root needs exactly one signature."""
    raw = read_yaml(directory / "fault_signatures.yaml")
    try:
        sigs = parse_named(raw, "signatures", Signature, field="fault")
    except (ValueError, TypeError) as exc:
        raise DomainError(str(exc)) from exc
    faults = load_domain_from(directory).faults  # the fault types in the same directory
    if unknown := set(sigs) - set(faults):
        raise DomainError(f"signatures for unknown fault types: {sorted(unknown)}")
    expected = {f.name for f in faults.values() if f.is_real}
    if missing := expected - set(sigs):
        raise DomainError(f"fault types without a signature: {sorted(missing)}")
    if extra := set(sigs) - expected:
        raise DomainError(f"signatures for fault types that have no root: {sorted(extra)}")
    for sig in sigs.values():
        if missing_keys := THRESHOLDS[sig.predicate] - sig.thresholds.keys():
            raise DomainError(f"{sig.fault} ({sig.predicate}): missing {sorted(missing_keys)}")
    return sigs


@cache
def load_signatures() -> dict[str, Signature]:
    """The project's fault signatures (cached)."""
    return load_signatures_from(DEFAULT_DIR)
