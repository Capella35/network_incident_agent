"""What the console and the ops agent show about an incident's root on the SYNTHETIC mesh
(milestone 10, step 7): its twins, and the sites the correlator's root would cut off or reroute.

PREDICTED, never observed: computed from the topology and the stored ranking
(`incidents.root_candidates`, `correlation.rank.Candidate.as_json`) only, never from ground truth
(Rule 6). Twins are candidates whose failure cuts off exactly the root's cells (`Index.
lost_cells`): the telemetry cannot tell them apart, so they are shown together (DECISIONS.md
2026-12-24).
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from typing import Any

from producer.topology import Index


def failed(candidate: Mapping[str, Any]) -> tuple[str, ...]:
    """What a stored candidate says failed: its node or link, or both links of a pair."""
    also = candidate.get("also")
    return (candidate["node_id"],) if also is None else (candidate["node_id"], also)


@dataclass(frozen=True)
class RootView:
    failed: tuple[str, ...]  # the top candidate's
    twins: tuple[tuple[str, ...], ...]  # other candidates with its footprint, in rank order
    cut_off: tuple[str, ...]  # sites with no route to the core while it is down (PREDICTED)
    rerouted: tuple[str, ...]  # sites on another route while it is down (PREDICTED)


def root_view(index: Index, candidates: Sequence[Mapping[str, Any]]) -> RootView | None:
    """The top candidate's view (module docstring); None for an incident with no candidate."""
    if not candidates:
        return None
    root = failed(candidates[0])
    footprint = index.lost_cells(frozenset(root))
    twins = tuple(
        f for c in candidates[1:] if index.lost_cells(frozenset(f := failed(c))) == footprint
    )
    down = frozenset(root)
    return RootView(root, twins, index.isolated_by(down), index.rerouted_by(down))
