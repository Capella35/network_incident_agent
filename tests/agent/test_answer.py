"""The answer check in code (milestone 5, step B; specs/06-ops-agent.md §5; guardrail A4): each
way an answer can be wrong is caught, and a right one passes."""

from __future__ import annotations

from typing import Any

import pytest

from agent import answer as ans
from agent.prompt import UNKNOWN
from agent.tools import Observation
from tests.agent.conftest import (
    ALARM,
    CELL,
    CELL_2,
    CELL_FAULT,
    CHANGE,
    CHANGE_FAULT,
    DOMAIN,
    INCIDENT,
    SITE,
    at,
    level,
    scope,
    world,
)

GASP = DOMAIN.entity("PowerEvent").make_id(n=3)


def checked(fault: str, supported: bool, incident: str = INCIDENT) -> Observation:
    result = {"results": [{"fault_type": fault, "supported": supported}], "citation": incident}
    return Observation("check_signature", {"fault_types": [fault]}, result=result)


def answer(**over: Any) -> ans.Answer:
    body: dict[str, Any] = {
        "answer": "cell down",
        "root_node": CELL,
        "fault_type": CELL_FAULT,
        "hypotheses": [
            {"fault_type": CELL_FAULT, "status": "supported",
             "checks": [{"predicate": "cell_down", "value": True, "citation": INCIDENT}]},
        ],
        "citations": [INCIDENT, ALARM],
    }  # fmt: skip
    return ans.Answer.model_validate(body | over)


def problems(a: ans.Answer, observations: list[Observation] | None = None, **db: Any) -> list[str]:
    sc, _ = scope(world(**db))
    return ans.problems(
        a, sc, INCIDENT, [checked(CELL_FAULT, True)] if observations is None else observations
    )


def test_a_right_answer_passes() -> None:
    assert problems(answer()) == []


def test_unknown_with_no_claims_passes() -> None:
    assert problems(answer(fault_type=UNKNOWN, root_node=None, hypotheses=[]), []) == []


def test_a_fabricated_citation_is_caught() -> None:
    fake = DOMAIN.entity("Alarm").make_id(uuid="99999999-0000-4000-8000-000000000000")
    assert problems(answer(citations=[INCIDENT, fake]), **{"FROM alarms": []}) == [
        f"citation {fake}: no such alarm in this run"
    ]


@pytest.mark.parametrize(
    ("cited", "rows_key", "rows", "reason"),
    [
        (
            ALARM,
            "FROM alarms",
            [{"alarm_id": ALARM, "interval_start": at(90)}],
            "outside the incident's span",
        ),
        (
            CHANGE,
            "FROM change_events",
            [{"change_id": CHANGE, "site_id": SITE, "applied_at": at(-600)}],
            "outside the incident's window",
        ),
        (
            GASP,
            "FROM power_events",
            [{"event_id": GASP, "sent_at": at(-600)}],
            "outside the incident's window",
        ),
        (
            GASP,
            "FROM power_events",
            [],
            "no such power event in this run",
        ),
        (
            "INC-not-an-id",
            None,
            None,
            "not an incident, alarm, change event, power event, topology node or link ID",
        ),
        (
            CELL_2,
            "SELECT node_id FROM topology_nodes",
            [{"node_id": CELL}],
            "no such topology node",
        ),
    ],
)
def test_citations_must_exist_and_fit_the_time_range(
    cited: str, rows_key: str | None, rows: Any, reason: str
) -> None:
    db = {} if rows_key is None else {rows_key: rows}
    found = problems(answer(citations=[INCIDENT, cited]), **db)
    assert any(cited in p and reason in p for p in found), found


def test_a_power_event_in_the_window_can_be_cited() -> None:
    sent = {"FROM power_events": [{"event_id": GASP, "sent_at": at(-5)}]}
    assert not [p for p in problems(answer(citations=[INCIDENT, GASP]), **sent) if GASP in p]


def test_another_incident_cannot_be_cited() -> None:
    other = DOMAIN.entity("Incident").make_id(uuid="11111111-0000-4000-8000-000000000000")
    assert problems(answer(citations=[other])) == [
        f"citation {other}: not the investigated incident"
    ]


def test_a_supported_claim_must_match_its_check() -> None:
    assert problems(answer(), [checked(CELL_FAULT, False)]) == [
        f"{CELL_FAULT} marked supported, but check_signature said not supported",
        f"fault_type {CELL_FAULT} is not supported by a check_signature result",
    ]


def test_a_claim_needs_a_check_of_this_incident() -> None:
    other = DOMAIN.entity("Incident").make_id(uuid="11111111-0000-4000-8000-000000000000")
    found = problems(answer(), [checked(CELL_FAULT, True, incident=other)])
    assert f"{CELL_FAULT} marked supported without a check_signature result" in found


def test_ruled_out_must_match_too() -> None:
    ruled = [{"fault_type": CHANGE_FAULT, "status": "ruled_out", "checks": []}]
    a = answer(hypotheses=[*answer().model_dump()["hypotheses"], *ruled])
    assert problems(a, [checked(CELL_FAULT, True), checked(CHANGE_FAULT, True)]) == [
        f"{CHANGE_FAULT} marked ruled_out, but check_signature said supported"
    ]


def test_one_batched_check_is_matched_type_by_type() -> None:
    ruled = [{"fault_type": CHANGE_FAULT, "status": "ruled_out", "checks": []}]
    a = answer(hypotheses=[*answer().model_dump()["hypotheses"], *ruled])
    results = [
        {"fault_type": CELL_FAULT, "supported": True},
        {"fault_type": CHANGE_FAULT, "supported": True},
    ]
    batch = Observation(
        "check_signature",
        {"fault_types": [CELL_FAULT, CHANGE_FAULT]},
        result={"results": results, "citation": INCIDENT},
    )
    assert problems(a, [batch]) == [
        f"{CHANGE_FAULT} marked ruled_out, but check_signature said supported"
    ]
    results[1]["supported"] = False
    assert problems(a, [batch]) == []


def test_the_root_must_fit_the_fault_and_cover_the_cells() -> None:
    under_site = {"SELECT root, node_id FROM down": [{"root": SITE, "node_id": CELL}]}
    assert problems(answer(root_node=SITE), **under_site) == [
        f"root_node {SITE} is a {level(SITE)}, not a root level of {CELL_FAULT}"
    ]
    elsewhere = problems(
        answer(root_node=CELL_2),
        **{
            "SELECT root, node_id FROM down": [{"root": CELL_2, "node_id": CELL_2}],
            "SELECT node_id FROM topology_nodes": [{"node_id": CELL_2}],
        },
    )
    assert elsewhere == [f"affected cells not under root_node {CELL_2}: ['{CELL}']"]
    assert problems(answer(root_node=None)) == [
        f"{CELL_FAULT} needs a root_node (a topology node or link ID)"
    ]


def test_a_fault_needing_a_change_event_must_cite_one_before_onset() -> None:
    hyp = [{"fault_type": CHANGE_FAULT, "status": "supported", "checks": []}]
    obs = [checked(CHANGE_FAULT, True)]
    under = {"SELECT root, node_id FROM down": [{"root": SITE, "node_id": CELL}]}
    base = answer(fault_type=CHANGE_FAULT, root_node=SITE, hypotheses=hyp, citations=[INCIDENT])
    assert problems(base, obs, **under) == [
        f"{CHANGE_FAULT} cites no change event on an affected site by the onset"
    ]
    assert problems(base.model_copy(update={"citations": [INCIDENT, CHANGE]}), obs, **under) == []


def test_names_outside_the_taxonomy_are_caught() -> None:
    a = answer(
        fault_type="gremlins",
        root_node=None,
        hypotheses=[{"fault_type": "gremlins", "status": "unknown"}],
    )
    found = problems(a, [])
    assert found[0].startswith("fault_type 'gremlins' is not one of")
    assert "hypothesis 'gremlins' is not a fault type" in found


def test_parse_reads_fenced_json_and_explains_what_is_wrong() -> None:
    text = "Here you go:\n```json\n" + answer().model_dump_json() + "\n```"
    assert ans.parse(text) == answer()
    with pytest.raises(ValueError, match="no JSON object"):
        ans.parse("the root is CELL-1-1")
    with pytest.raises(ValueError, match="not valid JSON"):
        ans.parse("{root: x}")
    with pytest.raises(ValueError, match="fault_type: Field required"):
        ans.parse('{"answer": "x"}')


# --- Milestone 10: a link as the root, on the MESH fixture (`conftest.MESH_ROWS`) -----------

LINK_FAULT = "link_cut"
KNOWN_LINKS = "SELECT link_id FROM topology_links"


def _link_answer(root: str, *cited: str) -> ans.Answer:
    hyp = [{"fault_type": LINK_FAULT, "status": "supported", "checks": []}]
    return answer(
        root_node=root, fault_type=LINK_FAULT, hypotheses=hyp, citations=[INCIDENT, *cited]
    )


def _link_problems(a: ans.Answer, links: list[str]) -> list[str]:
    rows = [{"link_id": k} for k in links]
    return problems(a, [checked(LINK_FAULT, True)], **{KNOWN_LINKS: rows})


def test_a_link_cutting_off_the_affected_site_is_a_valid_root() -> None:
    # LNK-1: SITE-1's only uplink, so cutting it cuts off CELL's site
    assert _link_problems(_link_answer("LNK-1", "LNK-1"), ["LNK-1"]) == []


def test_a_link_that_cuts_off_no_affected_site_is_refused() -> None:
    # LNK-2 is SITE-2's main uplink: SITE-2 reroutes, SITE-1 (CELL's site) is untouched
    assert _link_problems(_link_answer("LNK-2"), ["LNK-2"]) == [
        f"affected cells not under root_node LNK-2: ['{CELL}']"
    ]


def test_a_compound_cut_counts_the_other_cited_link() -> None:
    # the ring link alone reroutes nothing; with AGG-1's core uplink, AGG-1 is cut off
    assert _link_problems(_link_answer("LNK-5"), ["LNK-5"]) != []
    assert _link_problems(_link_answer("LNK-5", "LNK-6"), ["LNK-5", "LNK-6"]) == []


def test_a_cited_link_outside_a_compound_pair_does_not_widen_the_root() -> None:
    # LNK-1 (SITE-1's only uplink) is cited as context; with LNK-2 it is no compound pair, so
    # LNK-2 still explains nothing of SITE-1
    assert _link_problems(_link_answer("LNK-2", "LNK-1"), ["LNK-2", "LNK-1"]) == [
        f"affected cells not under root_node LNK-2: ['{CELL}']"
    ]


def test_an_unknown_link_is_neither_a_root_nor_a_citation() -> None:
    assert _link_problems(_link_answer("LNK-99"), []) == ["root_node LNK-99 does not exist"]
    found = problems(answer(citations=[INCIDENT, "LNK-99"]))
    assert found == ["citation LNK-99: no such transport link"]
