"""Root-node ranking for one incident (milestone 3, step 3; specs/04-correlation.md).

Candidates are the affected cells' lowest common ancestor and every ancestor up to the core of
the SYNTHETIC topology (for a single-cell incident: the cell, its site, ...) and, with transport
links (milestone 10), every aggregation node, link and compound link pair (`Index.
compound_pairs`) whose failure cuts off one of the incident's cells. A candidate's **footprint**
is the cells its failure cuts off (`Index.lost_cells`; on a tree, the cells under it). Each
candidate's score is `weights.signature * match + weights.coverage * coverage + weights.purity *
purity`:
- match: the best of the signatures whose fault type may have the candidate's level as root
  (`common.domain` root levels), in [0, 1]. "At least" thresholds are met or not (`_at_least`);
  the share of cells that fit and the onset spread are graded;
- coverage: the share of the footprint's cells that alarm in the incident;
- purity: the share of the incident's cells in the footprint.
Two failures with the same footprint ("twins": a site's power and its only uplink; an
aggregation node and the two ring links around it) look the same in the telemetry, so they rank
together, by their best score: first those a signature matches, then the simplest explanation:
one element before a pair, a node before a link, then the deeper candidate (DECISIONS.md
2026-12-24, Step 5). Other ties go the same way.

Milestone 11: when a site whose cells lost service in the evidence window (below the
`power_loss` signature's `traffic_ratio_max`: a cut or a power loss) ties with the link(s) whose
cut has its footprint, the site goes first only if it sent a SYNTHETIC dying gasp
(`common.power`) as it lost service (at that interval or the one before); if it is silent, the
links go before every node of that footprint (a site whose uplinks are cut stays powered and
sends nothing). Milestone 15: a "running on battery" alarm at most `battery_lookback` intervals
before it lost service counts as a gasp does. A site that only degraded (a config push) sends
no gasp either way, so its silence says nothing.

The consistency constraints (`specs/01-domain-model.md` §4) are checked on the top candidate;
violations are recorded, never hidden. Severity and team are the classifier's (M4). Predicates
read `evidence.COLUMNS` over the incident's span.
"""

from __future__ import annotations

import dataclasses
import itertools
import math
from collections.abc import Callable, Iterable, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from functools import cache
from typing import Any

import polars as pl

from common.alarms import AlarmMessage
from common.changes import ChangeEvent
from common.domain import load_domain
from common.domain.signatures import Predicate, load_signatures
from common.power import PowerEvent, PowerKind
from common.telemetry import INTERVAL
from correlation.config import Settings
from correlation.group import Incident
from producer.topology import Index


@dataclass(frozen=True)
class Candidate:
    node_id: str
    level: str  # topology entity type
    score: float
    signature: str | None  # the best-matching signature's fault type; None if none matches
    # Every signature that applies to the level: (fault type, match in [0, 1]), by fault type.
    matches: tuple[tuple[str, float], ...]
    # The score's other two terms, kept for diagnosis (Step 5): the share of the candidate's
    # footprint alarming, and the share of the incident's cells in it.
    coverage: float
    purity: float
    also: str | None = None  # a compound cut's second link (milestone 10; `node_id`: the first)

    @property
    def failed(self) -> tuple[str, ...]:
        """What the candidate says failed: its node or link, or both links of a pair."""
        return (self.node_id,) if self.also is None else (self.node_id, self.also)

    def as_json(self) -> dict[str, Any]:
        """One entry of `incidents.root_candidates`, with each signature's match: the checks
        behind the ranking, shown by the console."""
        out: dict[str, Any] = {
            "node_id": self.node_id,
            "score": self.score,
            "signature": self.signature,
            "matches": dict(self.matches),
        }
        return out if self.also is None else {**out, "also": self.also}


@dataclass(frozen=True)
class Ranking:
    candidates: tuple[Candidate, ...]  # best first
    violations: tuple[str, ...]  # consistency constraints the top candidate breaks

    @property
    def root(self) -> Candidate:
        return self.candidates[0]


@dataclass(frozen=True)
class Inputs:
    """What ranking reads besides the incident: the topology, `evidence.frame` rows (which ones:
    `correlation.evidence`), the run's change log, the settings, and the run's power events
    (milestone 11)."""

    index: Index
    evidence: pl.DataFrame
    changes: tuple[ChangeEvent, ...]
    settings: Settings
    power: tuple[PowerEvent, ...]


@dataclass(frozen=True)
class _Stats:
    """One cell's evidence over the incident's span (nulls skipped; NaN if none)."""

    min_traffic: float
    median_traffic: float
    peak_load: float
    peak_load_vs_baseline: float


@dataclass(frozen=True)
class _Case:
    """One incident as the predicates see it."""

    incident: Incident
    onsets: dict[str, datetime]  # cell -> its first alarm
    evidence: pl.DataFrame  # `Inputs.evidence` (a degradation is read from before the span)
    stats: dict[str, _Stats]  # cell -> its statistics over the span; missing if no rows
    index: Index
    changes: tuple[ChangeEvent, ...]
    span: pl.DataFrame  # the evidence rows `stats` summarize
    _drops: dict[float, dict[str, datetime]] = field(default_factory=dict)

    def down(self, cell: str, traffic_ratio_max: float) -> bool:
        s = self.stats.get(cell)
        return s is not None and s.min_traffic < traffic_ratio_max

    def drops(self, traffic_ratio_max: float) -> dict[str, datetime]:
        """Cell -> the first interval of the span its traffic is below `traffic_ratio_max`:
        when it lost service, which its first alarm may follow by the detector's delay."""
        if (found := self._drops.get(traffic_ratio_max)) is None:
            first = (
                self.span.filter(pl.col("traffic_ratio") < traffic_ratio_max)
                .group_by("cell_id")
                .agg(pl.col("interval_start").min())
            )
            found = self._drops[traffic_ratio_max] = dict(first.iter_rows())
        return found


@dataclass(frozen=True)
class _Target:
    """One candidate before scoring: what failed (`Candidate.failed`), its level, footprint."""

    failed: tuple[str, ...]
    level: str
    lost: tuple[str, ...]


def evidence_lookback() -> timedelta:
    """How far before an incident's first alarm `rank` reads evidence: a degradation is read
    from the change before it (`_degradation_after_change`), at most `alarm_lag_max_intervals`
    before the first alarm."""
    longest = max(
        (
            s.thresholds["alarm_lag_max_intervals"]
            for s in load_signatures().values()
            if s.predicate is Predicate.DEGRADATION_AFTER_CHANGE
        ),
        default=0.0,
    )
    return longest * INTERVAL


def onset_lookback() -> timedelta:
    """How long a gradual degradation runs before it would alarm at once: a degradation-after-
    change signature's lead + slope. The classifier's onset shape compares the first alarm with
    this span before it, not with the whole evidence lookback (hours of normal traffic)."""
    longest = max(
        (
            s.thresholds["change_lead_max_intervals"] + s.thresholds["slope_min_intervals"]
            for s in load_signatures().values()
            if s.predicate is Predicate.DEGRADATION_AFTER_CHANGE
        ),
        default=0.0,
    )
    return longest * INTERVAL


@dataclass(frozen=True)
class EvidenceWindow:
    """The `evidence.frame` rows `rank` reads for an incident: every cell under its aggregation
    nodes over [start, end] (`evidence_lookback` before its first alarm, to its last)."""

    cells: tuple[str, ...]
    start: datetime
    end: datetime
    span_start: datetime  # the incident's own span begins here (the lookback is before it)


def evidence_window(incident: Incident, index: Index) -> EvidenceWindow:
    return EvidenceWindow(
        cells=_cells_under(incident, index),
        start=incident.opened_at - evidence_lookback(),
        end=incident.updated_at,
        span_start=incident.opened_at,
    )


def _cells_under(incident: Incident, index: Index) -> tuple[str, ...]:
    return tuple(c for n in incident.aggregation_nodes for c in index.cells_under(n))


def rank(incident: Incident, alarms: Sequence[AlarmMessage], inputs: Inputs) -> Ranking:
    """The incident's ranked root candidates. `alarms` are its alarms (`incident.alarm_ids`).
    Raises `ValueError` if they are not exactly the incident's alarms."""
    if {a.alarm_id for a in alarms} != set(incident.alarm_ids):
        raise ValueError(f"{incident.incident_id}: alarms are not the incident's alarms")
    onsets: dict[str, datetime] = {}
    for a in sorted(alarms, key=lambda a: a.interval_start):
        onsets.setdefault(a.cell_id, a.interval_start)
    # A fixed row order: a mean over a group (`_degradation_after_change`) adds floats in row
    # order, and offline and streaming rows arrive in different orders (exact parity, Step 8).
    inputs = dataclasses.replace(inputs, evidence=inputs.evidence.sort("interval_start", "cell_id"))
    span = inputs.evidence.filter(
        pl.col("interval_start").is_between(incident.opened_at, incident.updated_at),
        pl.col("cell_id").is_in(_cells_under(incident, inputs.index)),
    )
    case = _Case(
        incident, onsets, inputs.evidence, _stats(span), inputs.index, inputs.changes, span
    )
    targets = _targets(incident, inputs.index)
    scored = [(x.lost, _candidate(x, case, inputs.settings)) for x in targets]
    candidates = ranked(scored, silent=_silent_sites(incident, scored, inputs))
    return Ranking(tuple(candidates), violations(candidates[0], incident, inputs))


def _silent_sites(
    incident: Incident, scored: Sequence[tuple[tuple[str, ...], Candidate]], inputs: Inputs
) -> frozenset[str]:
    """The site candidates that lost service in the incident's evidence window and sent no
    power message for it (`outage_power`). A site that only degraded (a config push) sends none
    either way, so it is not silent."""
    sent = outage_power(incident, inputs)
    sites = {c.node_id for _, c in scored if c.level == inputs.index.site_type}
    return frozenset(s for s in sites if s in sent and not sent[s])


def outage_power(incident: Incident, inputs: Inputs) -> dict[str, frozenset[PowerKind]]:
    """`power_sent` for the sites of the incident's evidence window."""
    window = evidence_window(incident, inputs.index)
    rows = inputs.evidence.filter(
        pl.col("cell_id").is_in(window.cells),
        pl.col("interval_start").is_between(window.start, window.end),
    )
    return power_sent(
        rows,
        inputs.power,
        opened_at=incident.opened_at,
        site_of=inputs.index.cell_sites(),
        battery_lookback=inputs.settings.battery_lookback,
    )


def power_sent(
    evidence: pl.DataFrame,
    power: Iterable[PowerEvent],
    *,
    opened_at: datetime,
    site_of: Mapping[str, str],
    battery_lookback: int,
) -> dict[str, frozenset[PowerKind]]:
    """For each site of `evidence` (`evidence.frame` rows) that lost service in the outage an
    incident opened at `opened_at` reports (`_lost_at`), which kinds of SYNTHETIC power message
    it sent for it: a dying gasp at that interval or the one before (it is sent as the power
    fails, so an earlier one reports something else); a battery alarm at most `battery_lookback`
    intervals before (0: none counts). A site that never lost service there (it only degraded, or
    is fine) is absent (every site, if no fault type loses power)."""
    if (floor := power_loss_floor()) is None:
        return {}
    down: dict[str, set[datetime]] = {}
    lost_service = evidence.filter(pl.col("traffic_ratio") < floor)
    for cell, at in lost_service.select("cell_id", "interval_start").iter_rows():
        down.setdefault(site_of[cell], set()).add(at)
    before = {PowerKind.DYING_GASP: INTERVAL}
    if battery_lookback:
        before[PowerKind.ON_BATTERY] = battery_lookback * INTERVAL
    power = tuple(power)
    sent: dict[str, frozenset[PowerKind]] = {}
    for site, intervals in down.items():
        lost = _lost_at(intervals, opened_at)
        sent[site] = frozenset(
            e.kind
            for e in power
            if e.site_id == site and e.kind in before and lost - before[e.kind] <= e.sent_at <= lost
        )
    return sent


@cache
def power_loss_floor() -> float | None:
    """The `traffic_ratio_max` under which a cell has lost service: a `power_loss` fault's
    signature's (a cut and a power loss both lose service, a degradation does not). None if no
    fault type loses power."""
    domain = load_domain()
    return max(
        (
            s.thresholds["traffic_ratio_max"]
            for s in load_signatures().values()
            if domain.fault(s.fault).power_loss
        ),
        default=None,
    )


def _lost_at(down: set[datetime], opened_at: datetime) -> datetime:
    """When a site lost service in the outage the incident reports, from its `down` intervals in
    the evidence window (offline evidence covers whole days): the start of the run of them
    nearest the incident's `opened_at` (the last one begun by then, else the first after)."""
    before = [d for d in down if d <= opened_at]
    at = max(before) if before else min(down)
    while at - INTERVAL in down:
        at -= INTERVAL
    return at


def ranked(
    scored: Sequence[tuple[tuple[str, ...], Candidate]], *, silent: frozenset[str] = frozenset()
) -> list[Candidate]:
    """`scored` (each candidate with its footprint, in `_targets`' order), best first. Twins
    (one footprint) rank as one: by their best score, then those a signature matches (no fault
    type is rooted at the core, the twin of its uplinks), then, where a `silent` site (no power
    message) ties with links, the links before every node (its uplinks were cut, not its power),
    then the simplest. Footprints that tie on score keep `_targets`' order (deeper first), as do
    the remaining ties (a stable sort)."""
    link = load_domain().transport_type().name
    best: dict[tuple[str, ...], float] = {}
    first: dict[tuple[str, ...], int] = {}
    for i, (lost, c) in enumerate(scored):
        best[lost] = max(c.score, best.get(lost, c.score))
        first.setdefault(lost, i)
    with_link = {lost for lost, c in scored if c.level == link}
    cut = {lost for lost, c in scored if c.node_id in silent and lost in with_link}
    return [
        c
        for _, c in sorted(
            scored,
            key=lambda lc: (
                -best[lc[0]],
                first[lc[0]],
                lc[1].signature is None,
                lc[0] in cut and lc[1].level != link,
                len(lc[1].failed),
                lc[1].level == link,
            ),
        )
    ]


def violations(top: Candidate, incident: Incident, inputs: Inputs) -> tuple[str, ...]:
    """The consistency constraints (`specs/01-domain-model.md` §4) `top` breaks as the root.
    The level and descendant checks cannot fail for `rank`'s own candidates; they guard a root
    chosen elsewhere (a stored or corrected root, M4)."""
    found: list[str] = []
    fault = None if top.signature is None else load_domain().fault(top.signature)
    if fault is None:
        found.append(f"root {top.node_id} ({top.level}) matches no fault type's signature")
    elif top.level not in fault.root_levels:
        found.append(f"root {top.node_id} is a {top.level}, not a root level of {fault.name}")
    lost = inputs.index.lost_cells(frozenset(top.failed))
    if outside := sorted(set(incident.affected_cells) - set(lost)):
        found.append(f"affected cells not cut off by root {'+'.join(top.failed)}: {outside}")
    if fault is not None and fault.needs_change_event:
        sites = {inputs.index.parent(c) for c in incident.affected_cells}
        if not any(
            c.site_id in sites and c.applied_at <= incident.opened_at for c in inputs.changes
        ):
            found.append(f"{fault.name} without a change event on an affected site by onset")
    return tuple(found)


def _stats(span: pl.DataFrame) -> dict[str, _Stats]:
    agg = span.group_by("cell_id").agg(
        pl.col("traffic_ratio").min().alias("min_traffic"),
        pl.col("traffic_ratio").median().alias("median_traffic"),
        pl.col("load_ratio").max().alias("peak_load"),
        pl.col("load_vs_baseline").max().alias("peak_load_vs_baseline"),
    )
    nan = float("nan")  # no non-null value: every comparison with it is False
    return {
        row.pop("cell_id"): _Stats(**{k: nan if v is None else v for k, v in row.items()})
        for row in agg.iter_rows(named=True)
    }


def _targets(incident: Incident, index: Index) -> list[_Target]:
    """The candidates' failures, in tie order: the tree ancestors deepest first (always: on a
    tree the core explains anything), then the transport failures whose footprint holds one of
    the incident's cells (aggregation nodes, links, compound pairs)."""
    tree = [
        ((n,), index.nodes[n].node_type) for n in index.common_ancestors(incident.affected_cells)
    ]
    transport = []
    if index.links:
        levels = {load_domain().transport_type().name, *_reachability_levels()}
        transport = [t for t in index.failures() if t[1] in levels and t not in tree]
    affected = set(incident.affected_cells)
    out = []
    for failed, level in tree + transport:
        lost = index.lost_cells(frozenset(failed))
        if (failed, level) in tree or not affected.isdisjoint(lost):
            out.append(_Target(failed, level, lost))
    return out


def _reachability_levels() -> set[str]:
    """The node levels a reachability fault (`Predicate.SITES_UNREACHABLE`) may be rooted at:
    those whose failure cuts sites off wherever their cells are (e.g. aggregation nodes)."""
    domain = load_domain()
    return {
        level
        for sig in load_signatures().values()
        if sig.predicate == Predicate.SITES_UNREACHABLE
        for level in domain.fault(sig.fault).root_levels
    }


def _candidate(target: _Target, case: _Case, settings: Settings) -> Candidate:
    matches = {
        sig.fault: PREDICATES[sig.predicate](target, case, sig.thresholds)
        for sig in load_signatures().values()
        if target.level in load_domain().fault(sig.fault).root_levels
    }
    best = max(matches, key=lambda f: (matches[f], f), default=None)
    match = matches[best] if best is not None else 0.0
    affected = case.incident.affected_cells
    lost = target.lost
    coverage = sum(c in case.onsets for c in lost) / len(lost) if lost else 0.0
    lost_set = set(lost)
    purity = sum(c in lost_set for c in affected) / len(affected)
    w = settings.weights
    first, *second = target.failed
    return Candidate(
        node_id=first,
        level=target.level,
        score=w.signature * match + w.coverage * coverage + w.purity * purity,
        signature=best if match > 0 else None,
        matches=tuple(sorted(matches.items())),
        coverage=coverage,
        purity=purity,
        also=second[0] if second else None,
    )


# --- Predicates: (candidate, case, thresholds) -> match in [0, 1] ------------------------


def _at_least(part: float, needed: float) -> float:
    # A signature's "at least" threshold is met or not: partial credit below it let one false
    # alarm rank its aggregation node as backhaul (1 of 2 sites alarming) above its own cell.
    return 1.0 if part >= needed else 0.0


def _spread_score(times: Sequence[datetime], max_intervals: float) -> float:
    """1 if the onsets lie within `max_intervals`, else that over their spread."""
    if not times:
        return 0.0
    spread = (max(times) - min(times)) / INTERVAL
    return 1.0 if spread <= max_intervals else max_intervals / spread


def _cell_down(target: _Target, case: _Case, t: dict[str, float]) -> float:
    """The cell's traffic below `traffic_ratio_max`, times the share of its site's other cells
    that are not."""
    node = target.failed[0]
    if not case.down(node, t["traffic_ratio_max"]):
        return 0.0
    site = case.index.parent(node) or node
    siblings = [c for c in case.index.cells_under(site) if c != node]
    if not siblings:
        return 1.0
    return sum(not case.down(c, t["traffic_ratio_max"]) for c in siblings) / len(siblings)


def _site_cells_down(target: _Target, case: _Case, t: dict[str, float]) -> float:
    """At least `cells_down_share_min` of the site's cells down, times their onset spread."""
    cells = case.index.cells_under(target.failed[0])
    down = [c for c in cells if case.down(c, t["traffic_ratio_max"])]
    onsets = [case.onsets[c] for c in down if c in case.onsets]
    share = _at_least(len(down) / len(cells), t["cells_down_share_min"])
    return share * _spread_score(onsets, t["onset_spread_max_intervals"])


def _sites_unreachable(target: _Target, case: _Case, t: dict[str, float]) -> float:
    """At least `sites_down_share_min` of the sites in the footprint (those the failure leaves
    without a path to the core) down, each with at least `cells_down_share_min` of its cells
    below `traffic_ratio_max`, times the spread of when their down cells lost traffic (not their
    first alarms: the detector's delay spreads those). Rerouted sites keep service: not required
    to alarm. An empty footprint (the failure cuts nothing off) is 0."""
    by_site: dict[str, list[str]] = {}
    for cell in target.lost:
        by_site.setdefault(case.index.parent(cell) or cell, []).append(cell)
    if not by_site:
        return 0.0
    down = {
        site: [c for c in cells if case.down(c, t["traffic_ratio_max"])]
        for site, cells in by_site.items()
    }
    sites_down = [
        s for s, cells in down.items() if len(cells) / len(by_site[s]) >= t["cells_down_share_min"]
    ]
    share = _at_least(len(sites_down) / len(by_site), t["sites_down_share_min"])
    drops = case.drops(t["traffic_ratio_max"])
    onsets = [drops[c] for s in sites_down for c in down[s] if c in drops]
    return share * _spread_score(onsets, t["onset_spread_max_intervals"])


def _overload(target: _Target, case: _Case, t: dict[str, float]) -> float:
    """The product of three shares of the candidate's cells: peak load above `load_ratio_min`,
    peak load above its baseline (MODELED latency and drops follow load), and median traffic at
    least its baseline (traffic not dropping)."""
    stats = [case.stats.get(c) for c in case.index.cells_under(target.failed[0])]

    def share(test: Callable[[_Stats], bool]) -> float:
        return sum(s is not None and test(s) for s in stats) / len(stats)

    return math.prod(
        (
            share(lambda s: s.peak_load > t["load_ratio_min"]),
            share(lambda s: s.peak_load_vs_baseline > 1.0),
            share(lambda s: s.median_traffic >= 1.0),
        )
    )


def _degradation_after_change(target: _Target, case: _Case, t: dict[str, float]) -> float:
    """A change on the site, at most `alarm_lag_max_intervals` before the first alarm, after
    which the site's mean traffic starts falling within `change_lead_max_intervals` and keeps
    falling for at least `slope_min_intervals`. A gradual degradation alarms partway down, often
    long after its change, so the decline is read from the change on, not from the first
    alarm."""
    declines = _change_declines(
        target.failed[0],
        case.incident,
        t,
        evidence=case.evidence,
        index=case.index,
        changes=case.changes,
    )
    return max((match for _, match in declines), default=0.0)


def _change_declines(
    site: str,
    incident: Incident,
    t: dict[str, float],
    *,
    evidence: pl.DataFrame,
    index: Index,
    changes: Sequence[ChangeEvent],
) -> list[tuple[ChangeEvent, float]]:
    """Each change on `site` within reach of `incident` (`_degradation_after_change`), with
    whether a decline follows it (1.0) or not (0.0)."""
    opened = incident.opened_at
    earliest = opened - t["alarm_lag_max_intervals"] * INTERVAL
    cells = index.cells_under(site)
    return [
        (c, _decline_after(evidence, cells, c.applied_at, incident.updated_at, t))
        for c in changes
        if c.site_id == site and earliest <= c.applied_at <= opened
    ]


def changes_with_decline(incident: Incident, inputs: Inputs) -> list[ChangeEvent]:
    """The changes on `incident`'s sites that a degradation-after-change signature accepts: a
    decline follows them. A harmless change (no decline after it) is not one, however close.
    Each change once, in change-log order."""
    site_of = inputs.index.cell_sites()
    sites = sorted({site_of[c] for c in incident.affected_cells})
    accepted = {
        change.change_id: change
        for s in load_signatures().values()
        if s.predicate is Predicate.DEGRADATION_AFTER_CHANGE
        for site in sites
        for change, match in _change_declines(
            site,
            incident,
            s.thresholds,
            evidence=inputs.evidence,
            index=inputs.index,
            changes=inputs.changes,
        )
        if match == 1.0
    }
    return [c for c in inputs.changes if c.change_id in accepted]


def _decline_after(
    evidence: pl.DataFrame,
    cells: Sequence[str],
    start: datetime,
    end: datetime,
    t: dict[str, float],
) -> float:
    traffic = (
        evidence.filter(
            pl.col("cell_id").is_in(cells), pl.col("interval_start").is_between(start, end)
        )
        # A fixed row order: a mean adds floats in row order, and offline and streaming rows
        # arrive in different orders (exact parity); sorting the few rows here, not the frame.
        .sort("interval_start", "cell_id")
        .group_by("interval_start", maintain_order=True)
        .agg(pl.col("traffic_ratio").mean())
        .sort("interval_start")["traffic_ratio"]
        .drop_nulls()
        .to_list()
    )
    falls = [after < before for before, after in itertools.pairwise(traffic)]
    starts = range(min(len(falls), int(t["change_lead_max_intervals"]) + 1))
    longest = max((_run(falls[i:]) for i in starts), default=0)
    return _at_least(longest, t["slope_min_intervals"])


def _run(falls: Sequence[bool]) -> int:
    """How many of `falls` are True before the first False."""
    return next((i for i, fell in enumerate(falls) if not fell), len(falls))


# Every `Predicate` has one (tests/correlation/test_rank.py).
PREDICATES: dict[Predicate, Callable[[_Target, _Case, dict[str, float]], float]] = {
    Predicate.CELL_DOWN: _cell_down,
    Predicate.SITE_CELLS_DOWN: _site_cells_down,
    Predicate.SITES_UNREACHABLE: _sites_unreachable,
    Predicate.OVERLOAD: _overload,
    Predicate.DEGRADATION_AFTER_CHANGE: _degradation_after_change,
}
