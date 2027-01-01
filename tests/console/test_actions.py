from __future__ import annotations

from datetime import UTC, datetime

import pytest

from console import actions
from console.actions import Correction, Refused
from tests.console.conftest import CELL, DOMAIN, NODE, FakeConn, node

LIFE = DOMAIN.lifecycle
(CORRECTS,) = LIFE.correcting()
PLAIN = next(name for name, a in LIFE.actions.items() if not a.corrects and LIFE.initial in a.from_)
REAL = next(f for f in DOMAIN.faults.values() if f.is_real and len(f.severities) == 1)
NONE = next(f for f in DOMAIN.faults.values() if not f.is_real)
ROOT = NODE[REAL.root_levels[0]]
SEEN = datetime(2026, 12, 31, 9, 0, tzinfo=UTC)  # the version the operator was shown
OK = Correction(REAL.name, ROOT, "seen on site")


def _act(conn: FakeConn, action: str, correction: Correction | None = None) -> str:
    return actions.act(
        conn, incident_id="INC-1", action=action, operator="anna", seen=SEEN, correction=correction
    )


@pytest.mark.parametrize("status", LIFE.states)
@pytest.mark.parametrize("action", list(LIFE.actions))
def test_only_lifecycle_transitions_are_allowed(status: str, action: str) -> None:
    spec = LIFE.actions[action]
    correction = OK if spec.corrects else None
    if status in spec.from_:
        assert actions.target(status, action, correction) == spec.to
    else:
        with pytest.raises(Refused, match=f"cannot {action}"):
            actions.target(status, action, correction)


def test_unknown_actions_are_refused() -> None:
    with pytest.raises(Refused, match="cannot reroute"):
        actions.target(LIFE.initial, "reroute", None)


def test_a_correction_goes_with_the_correcting_action_only() -> None:
    with pytest.raises(Refused, match="needs"):
        actions.target(LIFE.initial, CORRECTS, None)
    with pytest.raises(Refused, match="takes no"):
        actions.target(LIFE.initial, PLAIN, OK)


def test_an_action_updates_status_and_appends_its_audit_row() -> None:
    conn = FakeConn(LIFE.initial)
    to = _act(conn, PLAIN)
    assert to == LIFE.actions[PLAIN].to
    assert conn.written[0] == ("UPDATE", (to, "anna", None, "INC-1", LIFE.initial, SEEN))
    (audit,) = conn.audit()
    assert audit[:5] == ("INC-1", "anna", PLAIN, LIFE.initial, to)
    assert audit[5].obj == {}


def test_a_correction_is_stored_with_its_level_severity_and_team() -> None:
    conn = FakeConn(LIFE.initial)
    _act(conn, CORRECTS, OK)
    want = {
        "fault_category": REAL.name,
        "severity": REAL.severities[0],
        "owning_team": REAL.team,
        "root_node_id": ROOT,
        "root_node_level": REAL.root_levels[0],
        "note": "seen on site",
    }
    assert conn.written[0][1][2].obj == want
    assert conn.audit()[0][5].obj == {"correction": want}


def test_severity_follows_the_root_level_where_the_fault_has_several() -> None:
    fault = next(f for f in DOMAIN.faults.values() if f.severity_by_level)
    for level, severity in fault.severity_by_level.items():
        assert Correction(fault.name, NODE[level]).stored()["severity"] == severity


def test_a_link_cut_correction_takes_a_link_root() -> None:
    link = DOMAIN.transport_type()
    fault = next(f for f in DOMAIN.faults.values() if link.name in f.root_levels)
    stored = Correction(fault.name, link.make_id(n=3)).stored()
    assert (stored["root_node_id"], stored["root_node_level"]) == ("LNK-3", link.name)


def test_nothing_wrong_takes_no_root() -> None:
    assert Correction(NONE.name, None).stored() == {"fault_category": NONE.name, "note": ""}


@pytest.mark.parametrize(
    ("correction", "match"),
    [
        (Correction("unplugged", ROOT), "unknown fault category"),
        (Correction(REAL.name, None), "pick a root node"),
        (Correction(REAL.name, "not-a-node"), "pick a root node"),
        (
            Correction(REAL.name, next(n for lv, n in NODE.items() if lv not in REAL.root_levels)),
            "pick a root node",
        ),
    ],
)
def test_inconsistent_corrections_are_refused_before_any_write(
    correction: Correction, match: str
) -> None:
    conn = FakeConn(LIFE.initial)
    with pytest.raises(Refused, match=match):
        _act(conn, CORRECTS, correction)
    assert conn.written == []


def test_a_root_outside_the_incidents_topology_is_refused() -> None:
    elsewhere = node(REAL.root_levels[0], 9)
    conn = FakeConn(LIFE.initial)
    with pytest.raises(Refused, match="own topology"):
        _act(conn, CORRECTS, Correction(REAL.name, elsewhere))
    assert conn.written == []
    # a ranked candidate is allowed even outside the cells' chain
    conn = FakeConn(LIFE.initial, candidates=[{"node_id": elsewhere}])
    assert _act(conn, CORRECTS, Correction(REAL.name, elsewhere)) == LIFE.actions[CORRECTS].to


def test_correctable_roots_rank_candidates_first_then_core_down() -> None:
    conn = FakeConn(LIFE.initial)
    candidate = NODE[REAL.root_levels[0]]
    roots = actions.correctable_roots(conn, [CELL], [{"node_id": candidate}])
    rest = [n for n in NODE.values() if n != candidate]  # NODE is in level order, core first
    assert roots == [candidate, *rest]


def test_refusals_write_nothing() -> None:
    final = next(s for s in LIFE.states if not LIFE.actions_from(s))
    for conn, match in [
        (FakeConn(None), "no incident"),
        (FakeConn(final), "cannot"),
        (FakeConn(LIFE.initial, moved_meanwhile=True), "changed meanwhile"),
    ]:
        with pytest.raises(Refused, match=match):
            _act(conn, PLAIN)
        assert conn.written == []


def test_no_operator_no_action() -> None:
    conn = FakeConn(LIFE.initial)
    with pytest.raises(Refused, match="no logged-in operator"):
        actions.act(conn, incident_id="INC-1", action=PLAIN, operator="", seen=SEEN)
    assert conn.written == []
