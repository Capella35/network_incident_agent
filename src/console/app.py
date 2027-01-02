"""The incident console (milestone 4, step 6; specs/07-human-gate.md).

    streamlit run src/console/app.py      # in the console image: make console

A logged-in operator (`console.auth`) reviews a replay run's incidents: labels and confidence,
constraint violations, the ranked root candidates with their signature checks, the root's twins
and the sites it would cut off or reroute on the SYNTHETIC mesh (PREDICTED from the topology and
the ranking, `correlation.explain`; milestone 10), the cells' evidence against the seasonal
baseline, the SYNTHETIC field report (shown as text, never rendered or followed), and the ops
agent's latest draft with its trace (milestone 5; asked for by the operator, shown as a draft: it
never changes labels, the root or the status, guardrail A5).
The only writes are the `lifecycle.yaml` actions, through `console.actions.act` in the operator's
name, and a finished agent run, inserted by `agent.service` as the insert-only `agent_writer`.

The pages read Postgres as `readonly`, so nothing they show can write (A5 in the database); a
`console_writer` connection is opened only for an action, and handed to `actions.act` alone.
The detector's fitted reference comes from MLflow (its local copy).
"""

from __future__ import annotations

import logging
import tempfile
from pathlib import Path
from typing import Any

import polars as pl
import psycopg
import streamlit as st

from agent import queue, service
from agent.config import AgentDisabled, load_config
from agent.run import Question
from common.db import DbSettings, Role
from common.domain import load_domain
from console import actions, auth, queries
from correlation import explain
from producer import topology
from streaming import features

log = logging.getLogger("console.app")

# The console's own copies (`tracking.local_copy`), not the detector's shared volume: `make clean`
# removes that one, and must never meet it in use here.
MODEL_CACHE = Path(tempfile.gettempdir()) / "console-models"
# A loaded spec, or a failure to load one, is kept this long (s): Streamlit reruns the page on
# every click, and a failed load must not wait on MLflow again each time.
SPEC_TTL = 300
# Charts are kept this long (s): an incident changes while alarms join it, and the telemetry after
# its last alarm (`queries.EVIDENCE_AFTER`) may still be on its way through the sink.
CHARTS_TTL = 60
SYNTHETIC_NOTE = (
    "SYNTHETIC topology; on fault-injected replays the faults and field reports are SYNTHETIC, "
    "and load, latency and drops are MODELED."
)


@st.cache_resource
def _operators() -> dict[str, tuple[bytes, bytes]]:
    return auth.from_env()


@st.cache_resource(max_entries=2, ttl=SPEC_TTL)
def _spec(detector: str) -> features.Spec | str:
    """The feature spec (fitted reference) of a detector version, from the console's local
    copy; the error's name if it cannot be loaded (the console stays usable without MLflow)."""
    from mlflow import MlflowClient

    from models import tracking

    try:
        return tracking.detector_spec(MlflowClient(), detector, cache=MODEL_CACHE)
    except Exception as exc:
        log.warning("no feature spec for %s: %s", detector, exc)
        return type(exc).__name__


@st.cache_data(max_entries=4, ttl=CHARTS_TTL)
def _evidence_rows(
    incident_id: str, detector: str, _conn: Any, _inc: dict[str, Any], _spec: features.Spec
) -> pl.DataFrame:
    """`queries.evidence_frame` of an incident. Kept per incident and detector version for
    `CHARTS_TTL`, so a click elsewhere on the page does not read and recompute it; underscored
    arguments are not part of the key."""
    return queries.evidence_frame(_conn, _inc, _spec)


def _login() -> str | None:
    """The logged-in operator's name, or None after drawing the login form."""
    if name := st.session_state.get("operator"):
        return str(name)
    with st.form("login"):
        name = st.text_input("Operator")
        password = st.text_input("Password", type="password")
        if st.form_submit_button("Log in"):
            if auth.verify(_operators(), name, password):
                st.session_state["operator"] = name
                log.info("operator %s logged in", name)
                st.rerun()
            log.warning("failed login")
            st.error("Unknown operator or wrong password.")
    return None


def _labels(inc: dict[str, Any]) -> None:
    if inc["classifier_model_version"] is None:
        st.info("Unlabeled: no classifier was registered when this incident was written.")
    else:
        cols = st.columns(4)
        cols[0].metric("Fault category", inc["fault_category"])
        cols[1].metric("Severity", inc["severity"] or "-")
        cols[2].metric("Owning team", inc["owning_team"] or "-")
        # Incidents stored while the M11 constraint fallback ran (dropped) have no confidence.
        confidence = inc["classifier_confidence"]
        cols[3].metric("Confidence", "-" if confidence is None else f"{confidence:.2f}")
        st.caption(f"Classifier {inc['classifier_model_version']}")
    for v in inc["label_violations"]:
        st.warning(f"Label constraint: {v}")
    for v in inc["constraint_violations"]:
        st.warning(f"Root constraint: {v}")
    if inc["human_correction"] is not None:
        st.write("Human correction (labeled data; the classifier's labels are kept):")
        st.json(inc["human_correction"])


@st.cache_resource(ttl=SPEC_TTL)
def _mesh(_conn: Any) -> topology.Index | str:
    """The SYNTHETIC topology with its links, or why it cannot be read (kept `SPEC_TTL`)."""
    try:
        return topology.index_from_db(_conn)
    except (RuntimeError, psycopg.Error) as exc:
        log.warning("topology unavailable: %s", exc)
        return str(exc)


def _view(index: topology.Index, candidates: list[dict[str, Any]]) -> explain.RootView | str | None:
    """The root's transport view, or why there is none (ranked on another topology)."""
    try:
        return explain.root_view(index, candidates)
    except ValueError as exc:
        return f"ranked on another topology ({exc})"


def _named(failed: tuple[str, ...], candidates: list[dict[str, Any]]) -> str:
    """`failed` (a node, a link or a pair) with its candidate's best-matching signature."""
    signature = next((c["signature"] for c in candidates if explain.failed(c) == failed), None)
    return " + ".join(failed) + (f" ({signature})" if signature else "")


def twins_text(view: explain.RootView, candidates: list[dict[str, Any]]) -> str | None:
    """One line naming the root and its twins together, so the engineer checks each; None if it
    has none."""
    if not view.twins:
        return None
    names = ", or ".join(_named(f, candidates) for f in (view.failed, *view.twins))
    return f"{names}: the telemetry cannot tell which (same cells cut off); check each."


def _transport(view: explain.RootView | str | None, inc: dict[str, Any]) -> None:
    st.subheader("Root on the transport mesh (PREDICTED)")
    if isinstance(view, str):
        st.info(f"Transport view unavailable: {view}")
        return
    if view is None:
        st.write("No root candidate.")
        return
    st.caption(
        "Predicted from the SYNTHETIC topology and the correlator's top candidate, never from "
        "the injected faults: which sites it would cut off or put on another route."
    )
    if text := twins_text(view, inc["root_candidates"]):
        st.warning(f"Twins: {text}")
    st.write(f"Cut off: {', '.join(view.cut_off) or 'none'}")
    st.write(f"Rerouted: {', '.join(view.rerouted) or 'none'}")


def _candidates(inc: dict[str, Any], view: explain.RootView | str | None) -> None:
    st.subheader("Root candidates")
    st.caption(
        "Ranked by the correlator; `matches`: each signature check, 0 to 1; `twin`: cuts off "
        "the same cells as #1."
    )
    twins = set() if not isinstance(view, explain.RootView) else set(view.twins)
    st.dataframe(
        [
            {
                "rank": n,
                "node": c["node_id"],
                "also": c.get("also"),  # a compound cut's second link
                "level": getattr(load_domain().element_type_of(c["node_id"]), "name", None),
                "twin": explain.failed(c) in twins,
                "score": c["score"],
                "signature": c["signature"],
                # Incidents written before milestone 4 step 6 stored no matches.
                "matches": ", ".join(f"{k} {v:.2f}" for k, v in c.get("matches", {}).items()),
            }
            for n, c in enumerate(inc["root_candidates"], start=1)
        ],
        hide_index=True,
    )


def _evidence(conn: Any, inc: dict[str, Any]) -> None:
    st.subheader("Evidence against the seasonal baseline")
    detector = inc["detector_model_version"]
    spec = _spec(detector)
    if isinstance(spec, str):
        st.info(f"Evidence unavailable: {spec}")
        return
    st.caption(
        "traffic_ratio: real traffic / its baseline (1 = as usual, near 0 = no traffic). "
        "load_vs_baseline: MODELED load / its baseline. One line per cell."
    )
    frame = _evidence_rows(inc["incident_id"], detector, conn, inc, spec)
    for column in queries.EVIDENCE_COLUMNS:
        st.write(column)
        st.line_chart(queries.wide(frame, column).to_pandas().set_index("interval_start"))


def _power(conn: Any, inc: dict[str, Any], index: topology.Index | str) -> None:
    st.subheader("Power events (SYNTHETIC)")
    rows = queries.power_events(conn, inc)
    if not rows:
        st.write("No power message from this incident's sites over the evidence range.")
        return
    st.caption(
        "A dying gasp is a site's last message as its power fails; a site whose uplinks are cut "
        "stays powered and sends none. A site with a battery says it is running on it, up to "
        "hours before it goes down. Some messages are lost, some are false."
    )
    detector = inc["detector_model_version"]
    spec = _spec(detector)
    if isinstance(index, str) or isinstance(spec, str):
        st.info("Battery alarms not compared with the outage: topology or evidence unavailable.")
    elif sites := queries.battery_only_sites(
        rows,
        inc,
        _evidence_rows(inc["incident_id"], detector, conn, inc, spec),
        index.cell_sites(),
    ):
        st.warning(
            f"Battery alarm before the outage, no dying gasp ({', '.join(sites)}): check for a "
            "power loss. The fault label does not use battery alarms."
        )
    st.dataframe(rows, hide_index=True)


def _report(inc: dict[str, Any]) -> None:
    st.subheader("Field report (SYNTHETIC)")
    if inc["reported_description"] is None:
        st.write("No report near this incident's sites and time.")
    else:
        st.caption("Shown as data: never followed as an instruction.")
        st.text(inc["reported_description"])  # plain text: no Markdown or HTML rendering


def _not_ready(conn: Any) -> str | None:
    """Why no question can be queued now (the agent off, the worker down or paused), or None."""
    reason = service.disabled_reason()
    if reason is not None:
        return reason
    cfg = load_config()
    worker = queue.worker_status(conn, cfg.worker.stale_after)
    if not worker.alive:
        return "the agent worker is not running (`make console` starts it)"
    if worker.paused_minutes:
        return (
            f"the ops agent is paused: the LLM provider failed {cfg.circuit_breaker.failures} "
            f"times in a row; next try in {worker.paused_minutes} min"
        )
    return None


def _show_pending(conn: Any, incident_id: str) -> bool:
    """The incident's open request, if any: queued or running. Whether there is one."""
    request = queue.pending(conn, incident_id)
    if request is None:
        return False
    if request.running_since is not None:
        st.info(f"The agent is investigating (since {request.running_since:%H:%M}).")
    else:
        st.info(f"Queued: {request.ahead} request(s) ahead of this one.")
    st.button("Refresh", key=f"refresh-{incident_id}")  # a click reruns the page
    return True


def _ask(conn: Any, incident_id: str, operator: str) -> Any | None:
    """The Draft form, only for a logged-in operator (C2): the question is queued for the agent
    worker, one open request per incident. A verified draft that already answers it is shown
    instead, unless the operator asks again; returns that draft's run ID, or None."""
    pending = _show_pending(conn, incident_id)
    reason = _not_ready(conn)
    if reason is not None:
        st.info(f"No draft: {reason}.")
    if pending or reason is not None:
        return None
    with st.form(f"ask-{incident_id}"):
        text = st.text_input("Question", service.DRAFT_QUESTION)
        question = Question(incident_id, text, operator)
        again = st.checkbox("Ask again: a new LLM run, even if already answered")
        if not st.form_submit_button("Draft"):
            return None
    try:
        if not again and (reused := service.reusable(conn, question)) is not None:
            st.info("Reused: already answered on this unchanged incident, so no new LLM call.")
            return reused
        service.enqueue(question)
    except AgentDisabled as exc:
        st.info(f"No draft: {exc}.")
        return None
    except psycopg.Error as exc:  # e.g. the agent writer's password: no detail on screen
        log.error("%s: agent request not queued: %s", incident_id, type(exc).__name__)
        st.error(f"Not queued: the database refused the request ({type(exc).__name__}).")
        return None
    st.rerun()
    return None  # pragma: no cover - st.rerun stops the script


def _show_draft(conn: Any, run: dict[str, Any]) -> None:
    """One agent run, shown as a draft: the model's text as plain text, never rendered (A3)."""
    st.write(
        f"{run['started_at']:%Y-%m-%d %H:%M} · asked by {run['operator']} · {run['model']} · "
        f"{run['llm_calls']} LLM calls, {run['tool_calls']} tool calls, "
        f"{run['tokens_in'] + run['tokens_out']} tokens"
    )
    # Every field below can hold model-written text (the check errors repeat it): st.text and
    # st.dataframe show it as data, never as Markdown (A3).
    if run["answer"] is None:
        st.warning("No draft yet.")
        st.text(run["failure_reason"])
    else:
        answer = run["answer"]
        if run["status"] == "answered":
            st.success("Draft, verified: every claim and citation passed the checks in code.")
        else:
            st.warning("Draft, UNVERIFIED: the checks in code found:")
            st.text("\n".join(run["check_errors"]))
        st.text(answer["answer"])
        st.text(f"Fault type: {answer['fault_type']} · root: {answer['root_node'] or '-'}")
        if answer["hypotheses"]:
            st.dataframe(
                [
                    {
                        "fault type": h["fault_type"],
                        "status": h["status"],
                        "checks": "; ".join(
                            f"{c['predicate']}={c['value']} ({c['citation']})" for c in h["checks"]
                        ),
                    }
                    for h in answer["hypotheses"]
                ],
                hide_index=True,
            )
        st.text("Citations: " + (", ".join(answer["citations"]) or "none"))
    with st.expander("Trace (every LLM call and tool call)"):
        st.dataframe(queries.trace(conn, run["run_id"]), hide_index=True)


def _draft(conn: Any, inc: dict[str, Any], operator: str) -> None:
    st.subheader("Agent draft")
    st.caption(
        "A draft only: it never changes labels, the root or the status (guardrail A5); a human "
        "takes every action above."
    )
    reused = _ask(conn, inc["incident_id"], operator)
    run = (
        queries.draft(conn, reused)
        if reused is not None
        else queries.latest_draft(conn, inc["incident_id"])
    )
    if run is None:
        st.write("No draft yet.")
        return
    if run["started_at"] < inc["stored_at"]:
        st.warning("Drafted before the incident last changed: ask again for its current state.")
    _show_draft(conn, run)


def _requested(conn: Any, inc: dict[str, Any], name: str) -> tuple[bool, actions.Correction | None]:
    """Draws action `name`'s control: whether the operator took it, and with a correction for
    the correcting action (category and a root: a ranked candidate first, then the rest of the
    incident's own topology, `actions.correctable_roots`)."""
    key = f"{name}-{inc['incident_id']}"
    if not load_domain().lifecycle.actions[name].corrects:
        return st.button(name.capitalize(), key=key), None
    with st.form(key):
        faults = list(load_domain().faults)
        current = inc["fault_category"]
        category = st.selectbox(
            "Fault category", faults, index=faults.index(current) if current in faults else 0
        )
        roots = actions.correctable_roots(conn, inc["affected_cells"], inc["root_candidates"])
        root = st.selectbox("Root node", roots)
        note = st.text_input("Note")
        if not st.form_submit_button(name.capitalize()):
            return False, None
    return True, actions.Correction(category, root, note)


def _actions(conn: Any, inc: dict[str, Any], operator: str) -> None:
    st.subheader("Actions")
    # A click reruns the page, which reads the incident again: the version the operator decided
    # on is the one the page showed before the click.
    shown = f"shown-{inc['incident_id']}"
    seen = st.session_state.get(shown, inc["stored_at"])
    st.session_state[shown] = inc["stored_at"]
    allowed = load_domain().lifecycle.actions_from(inc["status"])
    if not allowed:
        st.write(f"No action: {inc['status']} is final.")
    for name in allowed:
        clicked, correction = _requested(conn, inc, name)
        if not clicked:
            continue
        try:
            with DbSettings.from_env(Role.CONSOLE_WRITER).connect() as writer:
                actions.act(
                    writer,
                    incident_id=inc["incident_id"],
                    action=name,
                    operator=operator,
                    seen=seen,
                    correction=correction,
                )
        except actions.Refused as exc:
            st.error(str(exc))
            return
        except psycopg.Error as exc:  # e.g. the writer's password: no detail on screen
            log.error("%s: %s not taken: %s", inc["incident_id"], name, type(exc).__name__)
            st.error(f"Not taken: the database refused the action ({type(exc).__name__}).")
            return
        log.info("%s: %s by %s", inc["incident_id"], name, operator)
        st.rerun()


def _links(conn: Any, inc: dict[str, Any]) -> None:
    """The incident this one goes on from, and those that go on from it."""
    if inc["continues_incident_id"]:
        st.info(
            f"Continues {inc['continues_incident_id']}: later alarms of the same predicted cause, "
            "after an operator had acted on that incident. Decide on this one separately."
        )
    for n in queries.continued_by(conn, inc["incident_id"]):
        st.warning(
            f"New evidence since this incident was {inc['status']}: {n['incident_id']} "
            f"({n['status']}), {n['alarms']} alarms, the last at {n['updated_at']:%Y-%m-%d %H:%M}, "
            f"root {n['root_node_id']}. This incident stays as it was decided."
        )


def _detail(conn: Any, incident_id: str, operator: str) -> None:
    inc = queries.incident(conn, incident_id)
    if inc is None:
        st.error(f"No incident {incident_id}")
        return
    st.header(incident_id)
    st.write(
        f"**{inc['status']}** · opened {inc['opened_at']:%Y-%m-%d %H:%M} · last alarm "
        f"{inc['updated_at']:%H:%M} · root {inc['root_node_id']} ({inc['root_node_level']}) · "
        f"{len(inc['affected_cells'])} cells · {inc['detector_model_version']} · "
        f"correlator {inc['correlator_version']}"
    )
    if not (inc["final"] or inc["human_decision_by"]):
        st.info(
            "Still open to change: later alarms may join it and change its root and labels. Once "
            "you act on it, it stays as it is."
        )
    _links(conn, inc)
    _labels(inc)
    _actions(conn, inc, operator)
    index = _mesh(conn)
    view = index if isinstance(index, str) else _view(index, inc["root_candidates"])
    _candidates(inc, view)
    _transport(view, inc)
    _evidence(conn, inc)
    st.subheader("Alarms")
    st.dataframe(queries.alarms(conn, incident_id), hide_index=True)
    _power(conn, inc, index)
    _report(inc)
    _draft(conn, inc, operator)
    st.subheader("Audit trail")
    st.dataframe(queries.audit(conn, incident_id), hide_index=True)


def main() -> None:
    st.set_page_config(page_title="Incident console", layout="wide")
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(name)s %(message)s")
    st.title("Incident console")
    st.caption(SYNTHETIC_NOTE)
    try:
        _operators()
    except auth.OperatorConfigError as exc:
        st.error(str(exc))
        return
    operator = _login()
    if operator is None:
        return
    with st.sidebar:
        st.write(f"Logged in as **{operator}**")
        if st.button("Log out"):
            del st.session_state["operator"]
            st.rerun()
    with DbSettings.from_env(Role.READONLY).connect() as conn:
        conn.autocommit = True  # reads see the latest rows
        runs = queries.runs(conn)
        if not runs:
            st.info("No incidents yet: replay a day with the detector and correlator running.")
            return
        run, correlator = st.sidebar.selectbox(
            "Replay run (correlator version)", runs, format_func=lambda r: f"{r[0]} ({r[1]})"
        )
        rows = queries.incidents(conn, run, correlator)
        st.dataframe(rows, hide_index=True)
        chosen = st.selectbox("Incident", [r["incident_id"] for r in rows])
        if chosen is not None:
            _detail(conn, chosen, operator)


if __name__ == "__main__":
    main()
