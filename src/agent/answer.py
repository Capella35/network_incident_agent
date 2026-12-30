"""The agent's structured answer and its check in code (milestone 5, step B;
specs/06-ops-agent.md §5; guardrail A4).

`parse` reads the model's final text as an `Answer`. `problems` lists why an answer cannot be
shown as verified, from the database (as `readonly`) and this run's own tool results:
- the fault type is in the taxonomy (a real fault, the no-fault label, or unknown);
- every hypothesis marked supported or ruled out matches a `check_signature` result of this run
  for the investigated incident, and a real fault type answered is one it supports;
- the root node exists, is at one of the fault's root levels and has every affected cell under
  it; a root link (milestone 10) exists and, with any other link the answer cites (a compound
  cut), cuts off or reroutes every affected cell's site on the SYNTHETIC mesh; a fault needing a
  change event cites one on an affected site by the onset (`specs/01-domain-model.md` §4);
- every cited ID exists in the run and fits the incident's time range: alarms inside its span,
  change events and (milestone 11) power events from `max_span` before its onset to its end
  (A4).
An empty list means verified.
"""

from __future__ import annotations

import json
import re
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import datetime
from typing import Any

from pydantic import Field, ValidationError

from agent import tools
from agent.prompt import UNKNOWN, Status
from agent.tools import DOMAIN, Observation, Scope
from common.domain.loader import FrozenModel, validation_reasons

_ALARM, _CHANGE, _INCIDENT, _POWER = (
    DOMAIN.entity(n) for n in ("Alarm", "ChangeEvent", "Incident", "PowerEvent")
)


class Check(FrozenModel):
    predicate: str
    value: Any = None
    citation: str


class Hypothesis(FrozenModel):
    fault_type: str
    status: Status
    checks: list[Check] = Field(default_factory=list)


class Answer(FrozenModel):
    answer: str
    root_node: str | None = None
    fault_type: str
    hypotheses: list[Hypothesis] = Field(default_factory=list)
    citations: list[str] = Field(default_factory=list)

    def cited(self) -> list[str]:
        """Every ID the answer cites, its hypotheses' checks included, once each."""
        ids = [*self.citations, *(c.citation for h in self.hypotheses for c in h.checks)]
        return list(dict.fromkeys(ids))


_JSON = re.compile(r"\{.*\}", re.DOTALL)


def parse(text: str | None) -> Answer:
    """The `Answer` in the model's final text (a JSON object, fenced or not). Raises
    `ValueError` saying what is wrong."""
    found = _JSON.search(text or "")
    if found is None:
        raise ValueError("the reply holds no JSON object")
    try:
        return Answer.model_validate(json.loads(found.group()))
    except json.JSONDecodeError as exc:
        raise ValueError(f"the reply is not valid JSON: {exc.msg}") from None
    except ValidationError as exc:
        reasons = validation_reasons(exc)
        raise ValueError(f"the answer does not fit the format: {reasons}") from None


def signature_results(observations: Sequence[Observation], incident_id: str) -> dict[str, bool]:
    """Fault type -> supported, from this run's `check_signature` results on the incident."""
    return {
        r["fault_type"]: r["supported"]
        for o in observations
        if o.tool == "check_signature" and o.result and o.result["citation"] == incident_id
        for r in o.result["results"]
    }


def problems(
    answer: Answer, scope: Scope, incident_id: str, observations: Sequence[Observation]
) -> list[str]:
    inc = tools.incident_record(scope, incident_id)
    checked = signature_results(observations, incident_id)
    return [
        *_taxonomy(answer),
        *_hypotheses(answer, checked),
        *_root(answer, scope, inc),
        *_citations(answer, scope, inc, incident_id),
    ]


def _taxonomy(answer: Answer) -> list[str]:
    allowed = [*DOMAIN.real_faults(), DOMAIN.no_fault(), UNKNOWN]
    found = (
        []
        if answer.fault_type in allowed
        else [f"fault_type {answer.fault_type!r} is not one of {allowed}"]
    )
    found += [
        f"hypothesis {h.fault_type!r} is not a fault type"
        for h in answer.hypotheses
        if h.fault_type not in DOMAIN.real_faults()
    ]
    return found


def _hypotheses(answer: Answer, checked: dict[str, bool]) -> list[str]:
    found = []
    for h in answer.hypotheses:
        if h.status == "unknown" or h.fault_type not in DOMAIN.real_faults():
            continue
        if h.fault_type not in checked:
            found.append(f"{h.fault_type} marked {h.status} without a check_signature result")
        elif checked[h.fault_type] != (h.status == "supported"):
            said = "supported" if checked[h.fault_type] else "not supported"
            found.append(f"{h.fault_type} marked {h.status}, but check_signature said {said}")
    if answer.fault_type in DOMAIN.real_faults() and not checked.get(answer.fault_type):
        found.append(f"fault_type {answer.fault_type} is not supported by a check_signature result")
    return found


def _root(answer: Answer, scope: Scope, inc: dict[str, Any]) -> list[str]:
    if answer.fault_type not in DOMAIN.real_faults():
        return []
    fault, root = DOMAIN.fault(answer.fault_type), answer.root_node
    level = None if root is None else DOMAIN.element_type_of(root)
    if root is None or level is None:
        return [f"{answer.fault_type} needs a root_node (a topology node or link ID)"]
    link = level == DOMAIN.transport_type()
    if not (tools.known_links if link else tools.known_nodes)(scope.conn, [root]):
        return [f"root_node {root} does not exist"]
    found = []
    if level.name not in fault.root_levels:
        found.append(f"root_node {root} is a {level.name}, not a root level of {fault.name}")
    if outside := sorted(set(inc["affected_cells"]) - _explained(answer, root, scope, link=link)):
        found.append(f"affected cells not under root_node {root}: {outside}")
    if fault.needs_change_event and not _change_before(answer, scope, inc):
        found.append(f"{fault.name} cites no change event on an affected site by the onset")
    return found


def _explained(answer: Answer, root: str, scope: Scope, *, link: bool) -> set[str]:
    """The cells a root explains: a node's cells under it; a link's, the cells of the sites it
    cuts off or reroutes, alone or with a cited link it forms a compound pair with (any other
    cited link is context, not a second failure)."""
    if not link:
        return set(tools.under(scope.conn, [root], tools.CELL)[root])
    index = tools.mesh(scope.conn)
    pairs = {frozenset(pair) for pair in index.compound_pairs()}
    downs = [frozenset({root})]
    downs += [d for i in answer.cited() if (d := frozenset({root, i})) in pairs]
    sites = {s for d in downs for s in (*index.isolated_by(d), *index.rerouted_by(d))}
    return {c for s in sites for c in index.cells_under(s)}


_CHANGES = (
    "SELECT change_id, site_id, applied_at FROM change_events "
    "WHERE replay_run_id = %s AND change_id = ANY(%s)"
)


def _change_before(answer: Answer, scope: Scope, inc: dict[str, Any]) -> bool:
    cited = [i for i in answer.cited() if _CHANGE.matches(i)]
    if not cited:
        return False
    sites = tools.parents(scope.conn, inc["affected_cells"])
    rows = scope.conn.execute(_CHANGES, (scope.run, cited)).fetchall()
    return any(site in sites and at <= inc["opened_at"] for _, site, at in rows)


_ALARMS = (
    "SELECT alarm_id, interval_start FROM alarms WHERE replay_run_id = %s AND alarm_id = ANY(%s)"
)
_POWER_EVENTS = (
    "SELECT event_id, sent_at FROM power_events WHERE replay_run_id = %s AND event_id = ANY(%s)"
)


@dataclass(frozen=True)
class _Known:
    """What the cited IDs are checked against: the investigated incident and its window, and
    which cited alarms, change events, power events and nodes exist (with their times)."""

    incident_id: str
    alarms: dict[str, datetime]
    changes: dict[str, datetime]
    power: dict[str, datetime]
    nodes: set[str]
    links: set[str]
    earliest: datetime  # a change or power event may precede the onset by `max_span`
    opened: datetime
    updated: datetime

    def problem(self, cited: str) -> str | None:
        if _INCIDENT.matches(cited):
            return None if cited == self.incident_id else "not the investigated incident"
        if _ALARM.matches(cited):
            return _within(self.alarms.get(cited), self.opened, self.updated, "alarm", "span")
        for entity, known, what in (
            (_CHANGE, self.changes, "change event"),
            (_POWER, self.power, "power event"),
        ):
            if entity.matches(cited):
                return _within(known.get(cited), self.earliest, self.updated, what, "window")
        if DOMAIN.topology_type_of(cited):
            return None if cited in self.nodes else "no such topology node"
        if DOMAIN.transport_type().matches(cited):
            return None if cited in self.links else "no such transport link"
        return "not an incident, alarm, change event, power event, topology node or link ID"


def _within(
    at: datetime | None, start: datetime, end: datetime, what: str, span: str
) -> str | None:
    if at is None:
        return f"no such {what} in this run"
    return None if start <= at <= end else f"{what} outside the incident's {span}"


def _citations(answer: Answer, scope: Scope, inc: dict[str, Any], incident_id: str) -> list[str]:
    cited = answer.cited()

    def rows(query: str, ids: list[str], *first: Any) -> list[Any]:
        return list(scope.conn.execute(query, (*first, ids)).fetchall()) if ids else []

    alarms = [i for i in cited if _ALARM.matches(i)]
    changes = [i for i in cited if _CHANGE.matches(i)]
    power = [i for i in cited if _POWER.matches(i)]
    nodes = [i for i in cited if DOMAIN.topology_type_of(i)]
    links = [i for i in cited if DOMAIN.transport_type().matches(i)]
    known = _Known(
        incident_id=incident_id,
        alarms=dict(rows(_ALARMS, alarms, scope.run)),
        changes={c: at for c, _, at in rows(_CHANGES, changes, scope.run)},
        power=dict(rows(_POWER_EVENTS, power, scope.run)),
        nodes=tools.known_nodes(scope.conn, nodes),
        links=tools.known_links(scope.conn, links),
        earliest=inc["opened_at"] - scope.limits.max_span,
        opened=inc["opened_at"],
        updated=inc["updated_at"],
    )
    return [f"citation {i}: {reason}" for i in cited if (reason := known.problem(i))]
