"""The console pages, run by Streamlit's test runner against an in-memory incident store."""

from __future__ import annotations

import uuid
from collections.abc import Iterator
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any

import psycopg
import pytest
import streamlit as st
from streamlit.testing.v1 import AppTest

import console.app
from agent import queue, service
from agent.run import Question
from common import telemetry
from common.db import DbSettings, Role
from console import auth
from models import tracking
from streaming import features
from tests.console.conftest import DOMAIN, NODE, FakeConn, Result
from tests.correlation.conftest import MESH
from tests.factories import flat_baseline, telemetry_frame
from tests.fakes import topology_rows

APP = str(Path(console.app.__file__))
PASSWORD = "a long enough secret"  # noqa: S105 - a test fixture, never a real login
LIFE = DOMAIN.lifecycle
FAULT = next(f for f in DOMAIN.faults.values() if f.is_real)
ROOT = NODE[FAULT.root_levels[0]]
APPROVE = next(n for n, a in LIFE.actions.items() if not a.corrects and LIFE.initial in a.from_)
TELEMETRY = telemetry_frame(n_cells=1, n_intervals=3)
CELL = TELEMETRY["cell_id"][0]
T0 = TELEMETRY["interval_start"].min()


def _incident() -> dict[str, Any]:
    root = {"node_id": ROOT, "score": 2.0, "signature": FAULT.name}
    return {
        "incident_id": "INC-1",
        "replay_run_id": "run-1",
        "opened_at": T0,
        "updated_at": T0,
        "affected_cells": [CELL],
        "root_node_id": ROOT,
        "root_node_level": FAULT.root_levels[0],
        "root_candidates": [{**root, "matches": {FAULT.name: 1.0}}],
        "constraint_violations": [],
        "detector_model_version": "detector/1",
        "correlator_version": "correlation/1",
        "fault_category": FAULT.name,
        "severity": FAULT.severities[0],
        "owning_team": FAULT.team,
        "classifier_confidence": 0.9,
        "classifier_model_version": "classifier/4",
        "label_violations": ["planted violation"],
        "reported_description": "**not markdown** <b>nor html</b>",
        "human_correction": None,
        "human_decision_by": None,
        "final": True,
        "continues_incident_id": None,
        "stored_at": datetime(2026, 12, 6, 8, 0),
    }


@dataclass
class Store(FakeConn):
    """`FakeConn` with the reads of the pages: one incident (its status is `FakeConn.status`),
    its audit rows (`FakeConn.audit`), the telemetry of its cell."""

    incident: dict[str, Any] = field(default_factory=_incident)
    autocommit: bool = False
    rows: list[dict[str, Any]] = field(default_factory=list)
    roles: list[Role] = field(default_factory=list)  # each connection's role, in order
    drafts: list[dict[str, Any]] = field(default_factory=list)  # `agent_runs` rows, newest first
    steps: list[dict[str, Any]] = field(default_factory=list)  # `agent_steps` rows
    later: list[dict[str, Any]] = field(default_factory=list)  # `queries.continued_by`'s
    power: list[dict[str, Any]] = field(default_factory=list)  # `power_events` rows
    # `topology_nodes` / `topology_links` rows by table (`tests.fakes.topology_rows`); none: the
    # topology is not loaded
    topology: dict[str, list[tuple[object, ...]]] = field(default_factory=dict)

    def __enter__(self) -> Store:
        return self

    def __exit__(self, *_exc: object) -> None:
        return None

    def cursor(self, row_factory: Any) -> Store:
        return self

    def _tuples(self, query: str) -> _Rows | None:
        """The reads answered with plain rows: telemetry, and the topology tables."""
        if "FROM telemetry_raw" in query:
            return _Rows(TELEMETRY.select(list(telemetry.ROW_SCHEMA)).rows())
        if '"topology_' in query:  # `producer.topology.index_from_db`
            return _Rows(self.topology.get(query.rsplit('"', 2)[-2], []))
        return None

    def execute(self, query: Any, params: tuple[Any, ...] = ()) -> Any:
        if not isinstance(query, str):  # composed with psycopg.sql
            query = query.as_string()
        if (rows := self._tuples(query)) is not None:
            return rows
        if not query.startswith("SELECT") or query.startswith("SELECT status"):
            return super().execute(query, params)  # the action path
        inc = {**self.incident, "status": self.status}
        stored = {
            "FROM agent_runs": self.drafts,
            "FROM agent_steps": self.steps,
            "FROM power_events": self.power,
            "WHERE continues_incident_id": self.later,
        }
        if found := [rows for table, rows in stored.items() if table in query]:
            self.rows = found[0]
        elif "GROUP BY replay_run_id" in query:
            self.rows = [{k: inc[k] for k in ("replay_run_id", "correlator_version")}]
        elif query.startswith("SELECT * FROM incidents"):
            self.rows = [inc]
        elif "FROM incidents" in query:
            self.rows = [{k: inc[k] for k in ("incident_id", "status", "fault_category")}]
        elif "FROM incident_audit" in query:
            self.rows = [{"actor": a[1], "action": a[2]} for a in self.audit()]
        else:  # the incident's alarms
            self.rows = []
        return self

    def fetchall(self) -> list[dict[str, Any]]:
        return self.rows


@dataclass
class _Rows(Result):
    all: list[tuple[Any, ...]] = field(default_factory=list)

    def __init__(self, rows: list[tuple[Any, ...]]) -> None:
        self.all = rows

    def fetchall(self) -> list[tuple[Any, ...]]:
        return self.all


@pytest.fixture
def store(monkeypatch: pytest.MonkeyPatch) -> Iterator[Store]:
    db = Store(status=LIFE.initial)
    monkeypatch.setenv(auth.ENV_VAR, auth.entry("anna", PASSWORD))
    monkeypatch.setenv("CONSOLE_WRITER_PASSWORD", "unused-by-the-fake")
    monkeypatch.setenv("READONLY_PASSWORD", "unused-by-the-fake")
    # No server (a closed local port, no retries): no evidence unless a test plants a spec.
    monkeypatch.setenv("MLFLOW_TRACKING_URI", "http://127.0.0.1:9")
    monkeypatch.setenv("MLFLOW_HTTP_REQUEST_MAX_RETRIES", "0")

    def connect(settings: DbSettings) -> Store:
        db.roles.append(settings.role)
        return db

    monkeypatch.setattr(DbSettings, "connect", connect)
    st.cache_resource.clear()
    st.cache_data.clear()
    yield db
    st.cache_resource.clear()
    st.cache_data.clear()


def _logged_in(password: str = PASSWORD) -> AppTest:
    at = AppTest.from_file(APP, default_timeout=30).run()
    at.text_input[0].input("anna")
    at.text_input[1].input(password)
    return at.button[0].click().run()


def _button(at: AppTest, label: str) -> Any:
    return next(b for b in at.button if b.label == label)


def test_nobody_gets_in_with_a_wrong_password(store: Store) -> None:
    at = _logged_in(PASSWORD + "!")
    assert [e.value for e in at.error] == ["Unknown operator or wrong password."]
    assert not at.dataframe  # no incident shown


def test_no_database_and_no_action_before_a_login(
    store: Store, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A1's console half: without a logged-in operator the page opens no connection at all."""

    def refuse(_self: DbSettings) -> Store:
        raise AssertionError("connected before a login")

    monkeypatch.setattr(DbSettings, "connect", refuse)
    for at in (AppTest.from_file(APP, default_timeout=30).run(), _logged_in(PASSWORD + "!")):
        assert not at.exception
        assert [b.label for b in at.button] == ["Log in"]


BATTERY = {"event_id": "PWR-1", "site_id": "SITE-1", "sent_at": T0, "kind": "on_battery"}


def test_the_incident_page_shows_its_sites_power_events(store: Store) -> None:
    at = _logged_in()
    assert "Power events (SYNTHETIC)" in [h.value for h in at.subheader]
    assert any("No power message" in m.value for m in at.markdown)
    store.power = [BATTERY]
    at.run()
    assert any("dying gasp is a site's last message" in c.value for c in at.caption)
    # no topology, no evidence: whether the site went down is unknown, and the page says so
    assert any("not compared with the outage" in i.value for i in at.info)
    assert not [w.value for w in at.warning if "Battery alarm" in w.value]


@pytest.mark.parametrize(
    ("baseline", "kinds", "warned"),
    [
        (10.0, ["on_battery"], True),  # far under its baseline: the site lost service
        (10.0, ["on_battery", "dying_gasp"], False),
        (1.0, ["on_battery"], False),  # traffic as usual: a false alarm, no outage
    ],
)
def test_the_page_warns_of_a_battery_alarm_only_before_an_outage(
    store: Store, monkeypatch: pytest.MonkeyPatch, baseline: float, kinds: list[str], warned: bool
) -> None:
    spec = features.Spec(features.load_config(), flat_baseline([CELL], mean=baseline))
    monkeypatch.setattr(tracking, "detector_spec", lambda *_a, **_k: spec)
    store.topology = topology_rows(MESH)
    store.power = [{**BATTERY, "event_id": f"PWR-{n}", "kind": k} for n, k in enumerate(kinds, 1)]
    at = _logged_in()
    assert not at.exception
    assert bool([w for w in at.warning if "no dying gasp (SITE-1)" in w.value]) is warned


def test_a_click_acts_on_the_version_the_page_showed(store: Store) -> None:
    """Milestone 16: alarms may join the incident between the page and the click."""
    shown = store.incident["stored_at"]
    at = _logged_in()
    store.incident["stored_at"] = shown + timedelta(minutes=10)
    _button(at, APPROVE.capitalize()).click().run()
    updated = next(params for verb, params in store.written if verb == "UPDATE")
    assert updated[-1] == shown  # the database refuses it: no longer the stored version


def test_an_incident_still_open_to_change_says_so(store: Store) -> None:
    at = _logged_in()
    assert not any("Still open to change" in i.value for i in at.info)
    store.incident["final"] = False
    at.run()
    assert any("Still open to change" in i.value for i in at.info)


def test_an_incident_and_the_one_that_continues_it_name_each_other(store: Store) -> None:
    at = _logged_in()
    assert not any("Continues" in i.value for i in at.info)
    assert not any("New evidence" in w.value for w in at.warning)
    store.incident["continues_incident_id"] = "INC-0"
    store.later = [
        {"incident_id": "INC-2", "status": "open", "root_node_id": ROOT, "updated_at": T0,
         "alarms": 90}
    ]  # fmt: skip
    at.run()
    assert any("Continues INC-0" in i.value for i in at.info)
    assert any("INC-2 (open), 90 alarms" in w.value for w in at.warning)
    assert store.written == []


def test_viewing_an_incident_and_its_draft_slot_writes_nothing(store: Store) -> None:
    """A5: the page, the agent's draft slot included, changes no incident field; only an
    operator's action writes (`console.actions`)."""
    at = _logged_in()
    assert "Agent draft" in [h.value for h in at.subheader]
    assert any("never changes labels, the root or the status" in c.value for c in at.caption)
    at.run()  # a rerun reads again
    assert store.written == []
    assert store.status == LIFE.initial
    assert set(store.roles) == {Role.READONLY}  # the pages never hold the writer


def test_only_the_action_gets_the_writer_connection(store: Store) -> None:
    at = _logged_in()
    before = len(store.roles)
    _button(at, APPROVE.capitalize()).click().run()
    opened = store.roles[before:]
    assert opened.count(Role.CONSOLE_WRITER) == 1  # for `actions.act`, then the page rereads
    assert opened[0] == Role.READONLY and opened[-1] == Role.READONLY


def test_a_writer_the_database_refuses_is_one_line_on_screen(
    store: Store, monkeypatch: pytest.MonkeyPatch
) -> None:
    def connect(settings: DbSettings) -> Store:
        if settings.role is Role.CONSOLE_WRITER:
            raise psycopg.OperationalError("password authentication failed for user")
        return store

    at = _logged_in()
    monkeypatch.setattr(DbSettings, "connect", connect)
    _button(at, APPROVE.capitalize()).click().run()
    assert not at.exception
    assert [e.value for e in at.error] == [
        "Not taken: the database refused the action (OperationalError)."
    ]
    assert store.written == []


def test_the_root_choices_are_the_candidates_then_the_incidents_own_topology(
    store: Store,
) -> None:
    at = _logged_in()
    (roots,) = [s for s in at.selectbox if s.label == "Root node"]
    assert roots.options[0] == ROOT  # the ranked candidate first
    assert set(roots.options) == set(NODE.values())  # its cell, site, aggregation node, core


def test_an_incident_stored_without_a_confidence_shows_a_dash(store: Store) -> None:
    store.incident |= {"classifier_confidence": None}
    at = _logged_in()
    assert not at.exception
    assert at.metric[3].value == "-"


def test_an_operator_sees_the_incident_and_approves_it(store: Store) -> None:
    at = _logged_in()
    assert not at.exception
    assert at.metric[0].value == FAULT.name
    assert any("planted violation" in w.value for w in at.warning)
    # The SYNTHETIC report is plain text, not rendered Markdown.
    assert [t.value for t in at.text] == [store.incident["reported_description"]]
    assert any("Evidence unavailable" in i.value for i in at.info)
    _button(at, APPROVE.capitalize()).click().run()
    assert store.status == LIFE.actions[APPROVE].to
    assert [a[1:5] for a in store.audit()] == [
        ("anna", APPROVE, LIFE.initial, LIFE.actions[APPROVE].to)
    ]


def test_a_correction_from_the_form_is_stored_in_the_operators_name(store: Store) -> None:
    at = _logged_in()
    at.text_input[-1].input("checked on site")
    _button(at, "Correct").click().run()
    assert not at.error
    (correcting,) = LIFE.correcting()
    (audit,) = store.audit()
    assert audit[1:3] == ("anna", correcting)
    assert audit[5].obj["correction"]["note"] == "checked on site"


def test_a_final_incident_offers_no_action(store: Store) -> None:
    final = next(s for s in LIFE.states if not LIFE.actions_from(s))
    store.status = final
    at = _logged_in()
    assert f"No action: {final} is final." in [m.value for m in at.markdown]
    assert not any(b.label == APPROVE.capitalize() for b in at.button)


def test_a_status_changed_meanwhile_is_refused_on_screen(store: Store) -> None:
    store.moved_meanwhile = True
    at = _logged_in()
    _button(at, APPROVE.capitalize()).click().run()
    assert any("changed meanwhile" in e.value for e in at.error)
    assert store.audit() == []


def test_no_operators_configured_means_no_login_form(
    store: Store, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv(auth.ENV_VAR, "")
    at = AppTest.from_file(APP, default_timeout=30).run()
    assert "make console-user" in at.error[0].value
    assert not at.text_input


def test_the_evidence_charts_the_cells_against_their_baseline(
    store: Store, monkeypatch: pytest.MonkeyPatch
) -> None:
    spec = features.Spec(features.load_config(), flat_baseline([CELL]))
    monkeypatch.setattr(tracking, "detector_spec", lambda *_a, **_k: spec)
    at = _logged_in()
    assert not at.exception
    assert not any("Evidence unavailable" in i.value for i in at.info)
    charts = at.get("vega_lite_chart")
    assert len(charts) == 2


# --- The agent's draft (milestone 5, step C) ------------------------------------------------


def _draft(**over: Any) -> dict[str, Any]:
    answer = {
        "answer": "**bold?** <b>no</b>", "root_node": CELL, "fault_type": "x",
        "hypotheses": [{"fault_type": "x", "status": "supported",
                        "checks": [{"predicate": "p", "value": True, "citation": "INC-1"}]}],
        "citations": ["INC-1"],
    }  # fmt: skip
    row = {
        "run_id": "r1", "question": "why?", "operator": "anna", "model": "m",
        "status": "answered", "answer": answer, "check_errors": [], "failure_reason": None,
        "llm_calls": 3, "tool_calls": 2, "tokens_in": 100, "tokens_out": 20,
        "started_at": datetime(2026, 12, 6, 9, 0), "finished_at": datetime(2026, 12, 6, 9, 1),
    }  # fmt: skip
    return row | over


def test_a_draft_older_than_the_incident_says_so(store: Store) -> None:
    store.drafts = [_draft()]
    at = _logged_in()
    assert not any("before the incident last changed" in w.value for w in at.warning)
    store.incident["stored_at"] = datetime(2026, 12, 6, 9, 30)
    at.run()
    assert any("before the incident last changed" in w.value for w in at.warning)


def test_with_the_agent_off_the_page_says_so_and_offers_no_draft(store: Store) -> None:
    at = _logged_in()
    assert any("the ops agent is off" in i.value for i in at.info)
    assert "Draft" not in [b.label for b in at.button]
    assert "No draft yet." in [m.value for m in at.markdown]


@pytest.fixture
def agent_on(monkeypatch: pytest.MonkeyPatch) -> list[Question]:
    """The agent switched on, its worker up and idle, `service.enqueue` replaced: records each
    question queued."""
    asked: list[Question] = []
    monkeypatch.setenv("AGENT_ENABLED", "true")
    monkeypatch.setenv("LLM_PROVIDER", "openai")
    monkeypatch.setenv("LLM_MODEL", "m")
    monkeypatch.setenv("LLM_API_KEY", "fake-key")
    monkeypatch.setattr(service, "enqueue", asked.append)
    monkeypatch.setattr(service, "reusable", lambda _conn, _q: None)
    monkeypatch.setattr(queue, "worker_status", lambda _conn, _stale: queue.WorkerStatus(1, 0))
    return asked


def test_the_draft_button_queues_once_in_the_operators_name(
    store: Store, agent_on: list[Question]
) -> None:
    at = _logged_in()
    _button(at, "Draft").click().run()
    assert [(q.incident_id, q.operator, q.text) for q in agent_on] == [
        (store.incident["incident_id"], "anna", service.DRAFT_QUESTION)
    ]
    assert store.written == [] and set(store.roles) == {Role.READONLY}  # A5: no incident write


def test_a_request_the_database_refuses_is_one_line_on_screen(
    store: Store, agent_on: list[Question], monkeypatch: pytest.MonkeyPatch
) -> None:
    def refuse(_question: Question) -> None:
        raise psycopg.OperationalError("password authentication failed for agent_writer")

    monkeypatch.setattr(service, "enqueue", refuse)
    at = _logged_in()
    _button(at, "Draft").click().run()
    assert [e.value for e in at.error] == [
        "Not queued: the database refused the request (OperationalError)."
    ]


def test_an_answered_question_is_reused_without_a_new_run(
    store: Store, agent_on: list[Question], monkeypatch: pytest.MonkeyPatch
) -> None:
    store.drafts = [_draft()]
    monkeypatch.setattr(service, "reusable", lambda _conn, _q: "r1")
    at = _logged_in()
    _button(at, "Draft").click().run()
    assert agent_on == []  # no LLM run
    assert any(i.value.startswith("Reused: already answered") for i in at.info)
    assert any(s.value.startswith("Draft, verified") for s in at.success)


@pytest.mark.parametrize(
    ("status", "says"),
    [
        (queue.WorkerStatus(alive=0, paused_minutes=0), "the agent worker is not running"),
        (queue.WorkerStatus(alive=1, paused_minutes=4),
         "the ops agent is paused: the LLM provider failed 3 times in a row; next try in 4 min"),
    ],
)  # fmt: skip
def test_with_the_worker_down_or_paused_the_page_says_so_and_offers_no_draft(
    store: Store,
    agent_on: list[Question],
    monkeypatch: pytest.MonkeyPatch,
    status: queue.WorkerStatus,
    says: str,
) -> None:
    monkeypatch.setattr(queue, "worker_status", lambda _conn, _stale: status)
    at = _logged_in()
    assert any(says in i.value for i in at.info)
    assert "Draft" not in [b.label for b in at.button] and agent_on == []


@pytest.mark.parametrize(
    ("running_since", "says"),
    [(None, "Queued: 2 request(s) ahead of this one."),
     (datetime(2026, 12, 22, 9, 30), "The agent is investigating (since 09:30).")],
)  # fmt: skip
def test_an_open_request_is_shown_instead_of_the_form(
    store: Store,
    agent_on: list[Question],
    monkeypatch: pytest.MonkeyPatch,
    running_since: datetime | None,
    says: str,
) -> None:
    request = queue.Pending(uuid.uuid4(), "why?", running_since, ahead=2)
    monkeypatch.setattr(queue, "pending", lambda _conn, _incident: request)
    at = _logged_in()
    assert says in [i.value for i in at.info]
    assert "Refresh" in [b.label for b in at.button] and "Draft" not in [b.label for b in at.button]


def test_ask_again_starts_a_new_run_even_when_one_is_reusable(
    store: Store, agent_on: list[Question], monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(service, "reusable", lambda _conn, _q: "r1")
    at = _logged_in()
    at.checkbox[0].check()
    _button(at, "Draft").click().run()
    assert len(agent_on) == 1


def test_a_verified_draft_is_shown_as_a_draft_with_its_text_unrendered(store: Store) -> None:
    store.drafts = [_draft()]
    store.steps = [{"step": 1, "kind": "llm", "model": "m", "outcome": "ok"}]
    at = _logged_in()
    assert any(s.value.startswith("Draft, verified") for s in at.success)
    texts = [t.value for t in at.text]
    assert "**bold?** <b>no</b>" in texts  # plain text, never rendered
    assert "Citations: INC-1" in texts


def test_an_unverified_draft_says_why(store: Store) -> None:
    bad = "citation ![x](http://host/leak): no such alarm"  # model-written: never rendered (A3)
    store.drafts = [_draft(status="unverified", check_errors=[bad])]
    at = _logged_in()
    assert any("UNVERIFIED" in w.value for w in at.warning)
    assert bad in [t.value for t in at.text]


def test_a_failed_run_shows_no_draft_yet_with_its_reason(store: Store) -> None:
    store.drafts = [_draft(status="failed", answer=None, failure_reason="gave up after 3 retries")]
    at = _logged_in()
    assert any(w.value == "No draft yet." for w in at.warning)
    assert "gave up after 3 retries" in [t.value for t in at.text]


# SITE-1 down on the MESH fixture: its only uplink and the pair cutting AGG-1 off are its twins.
SITE_DOWN = [
    {"node_id": "SITE-1", "score": 0.9, "signature": "site_power", "matches": {}},
    {"node_id": "LNK-1", "score": 0.9, "signature": "link_cut", "matches": {}},
    {"node_id": "LNK-5", "also": "LNK-6", "score": 0.9, "signature": None, "matches": {}},
]


def test_the_root_is_shown_with_its_twins_and_predicted_effect(store: Store) -> None:
    store.topology = topology_rows(MESH)
    store.incident["root_candidates"] = SITE_DOWN
    at = _logged_in()
    assert not at.exception
    assert any(
        w.value == "Twins: SITE-1 (site_power), or LNK-1 (link_cut), or LNK-5 + LNK-6: the "
        "telemetry cannot tell which (same cells cut off); check each."
        for w in at.warning
    )
    shown = [m.value for m in at.markdown]
    assert "Cut off: SITE-1" in shown and "Rerouted: none" in shown


def test_an_incident_ranked_on_another_topology_shows_no_transport_view(store: Store) -> None:
    store.topology = topology_rows(MESH)
    store.incident["root_candidates"] = [{**SITE_DOWN[0], "node_id": "LNK-99"}]
    at = _logged_in()
    assert not at.exception
    assert any("unavailable: ranked on another topology" in i.value for i in at.info)


def test_without_a_loaded_topology_the_transport_view_says_so(store: Store) -> None:
    at = _logged_in()
    assert not at.exception
    assert any("Transport view unavailable: topology_nodes is empty" in i.value for i in at.info)
