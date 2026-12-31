"""One incident per cause (milestone 13; specs/04-correlation.md).

`correlation.group` joins every alarm of one transport segment within its window, so two unrelated
faults can share an incident; its candidates then start at their common ancestor, and a failed
cell or site is not even on the list. `split` takes such an incident apart:

1. If the incident's #1 root matches a signature and its failure cuts off every alarming cell, one
   cause explains the incident: it stays whole.
2. Otherwise the best root that a signature matches is found, among the incident's own candidates
   and the #1 root of each alarming site alone. The alarms on the cells it cuts off are a part;
   the others are looked at again in the same way, until one root explains them all or none is
   found.
3. A later part becomes an incident of its own only if its own #1 root matches a signature and cuts
   off all its cells, and it does not open in the same interval as the first part: one failure
   takes its cells down together, so parts that open together are most likely one cause. The
   others (also stray alarms, and sites a cut only slowed) stay with the first part.
4. Beside a failed node or link, a part whose #1 root matches the overload signature stays too
   (milestone 14, `keep_overload`): the rerouted traffic overloads neighbor sites, which is an
   effect of the failure and not a second one.

Known limits: two faults on the same cells one after the other, or that alarm in the same interval,
are not separated; one failure whose sites first alarm in different intervals comes apart if no root
matches the whole incident. Every alarm ends in exactly one part. Reads detector output, evidence
and the SYNTHETIC topology only, never ground truth (Rule 6).
"""

from __future__ import annotations

from collections import defaultdict
from collections.abc import Sequence

from common.alarms import AlarmMessage
from common.domain.signatures import Predicate, load_signatures
from correlation.group import Incident, part
from correlation.rank import Candidate, Inputs, Ranking, rank
from producer.topology import Index


def split(
    incident: Incident, alarms: Sequence[AlarmMessage], inputs: Inputs
) -> list[tuple[Incident, Ranking]]:
    """`incident`, or its parts, each ranked; the part of the best-explained root first.
    `alarms` and `inputs` as `rank`; the incident's evidence window covers its parts'. Unchanged
    if `inputs.settings.split` is off."""
    whole = (incident, rank(incident, alarms, inputs))
    if not inputs.settings.split or _explained(whole[1]):
        return [whole]
    first, *others = _parts(*whole, alarms, inputs)
    opened = min(a.interval_start for a in first)
    rerouting = inputs.settings.keep_overload and _matches(
        rank(part(incident, first, inputs.index), first, inputs), Predicate.SITES_UNREACHABLE
    )
    leaving = []
    for own in others:
        inc = part(incident, own, inputs.index)
        ranking = rank(inc, own, inputs)
        effect = rerouting and _matches(ranking, Predicate.OVERLOAD)
        if inc.opened_at != opened and _explained(ranking) and not effect:
            leaving.append((inc, ranking))
        else:
            first = [*first, *own]
    if not leaving:
        return [whole]
    inc = part(incident, first, inputs.index)
    return [(inc, rank(inc, first, inputs)), *leaving]


def _parts(
    incident: Incident, ranking: Ranking, alarms: Sequence[AlarmMessage], inputs: Inputs
) -> list[list[AlarmMessage]]:
    """`alarms` by the root that cuts their cells off, best root first; the last part may hold
    what no root explains."""
    parts, rest = [], list(alarms)
    while not _explained(ranking):
        footprint = _best_footprint(incident, rest, ranking, inputs)
        own = [a for a in rest if a.cell_id in footprint]
        if not own or len(own) == len(rest):
            break
        parts.append(own)
        rest = [a for a in rest if a.cell_id not in footprint]
        incident = part(incident, rest, inputs.index)
        ranking = rank(incident, rest, inputs)
    return [*parts, rest]


def _footprint(root: Candidate, index: Index) -> frozenset[str]:
    return frozenset(index.lost_cells(frozenset(root.failed)))


def _explained(ranking: Ranking) -> bool:
    """One cause explains the incident: its #1 root matches a signature and cuts off all its
    cells."""
    return ranking.root.signature is not None and ranking.root.purity == 1


def _matches(ranking: Ranking, predicate: Predicate) -> bool:
    signature = ranking.root.signature
    return signature is not None and load_signatures()[signature].predicate is predicate


def _best_footprint(
    incident: Incident, alarms: Sequence[AlarmMessage], ranking: Ranking, inputs: Inputs
) -> frozenset[str]:
    """The cells cut off by the best root a signature matches (module docstring, step 2), scored
    as `rank` does, purity over the whole incident; ties go to the one cutting off more of the
    incident's cells. Empty if there is none, or if all alarms are on one site."""
    by_site: dict[str, list[AlarmMessage]] = defaultdict(list)
    for a in alarms:
        by_site[a.site_id].append(a)
    if len(by_site) == 1:
        return frozenset()
    cells = frozenset(incident.affected_cells)
    found = [(c.score, c) for c in ranking.candidates if c.signature is not None]
    for own in by_site.values():
        root = rank(part(incident, own, inputs.index), own, inputs).root
        if root.signature is not None:
            purity = len(cells & _footprint(root, inputs.index)) / len(cells)
            found.append(
                (root.score + inputs.settings.weights.purity * (purity - root.purity), root)
            )
    options = [(score, _footprint(c, inputs.index), c.node_id) for score, c in found]
    options = [o for o in options if o[1] & cells]
    if not options:
        return frozenset()
    return max(options, key=lambda o: (o[0], len(o[1] & cells), o[2]))[1]
