"""The agent eval: the frozen question set, run once, graded in code (milestone 5, step D;
specs/09-evals.md "Agent eval design"; guardrail C7).

    make agent-eval

Each investigation of `evals/cases/agent/validation.jsonl` (`agent_questions`) is one agent run
through the console's own core (`agent.service.investigate_and_store`: same tools, prompt, caps,
answer check and storage), asked by `service.EVAL_OPERATOR` (the console never shows these runs
as drafts) on the configured model with the **fallback off** (C7: one model is measured). Runs
are `PAUSE_S` apart, so one run's per-minute tokens are spent before the next starts (each run
has its own limiter, C5). Never in CI: it calls the LLM (C7). Refused if the ground truth
changed since the set was frozen.

Grading is exact and deterministic (no LLM judge): IDs and enums match or not, a change-event
question compares the cited change event IDs with the expected set. A failed run gets every one
of its questions wrong. Also reported, not bars: the unverified rate (runs whose answer failed
the code check after the retry) and the hallucinated-entity rate (answers citing an ID that does
not exist). One MLflow run in `detector-evaluation` (`report.md`, `cases.csv`). The incidents and
faults are SYNTHETIC, on validation days: the honest numbers come at M6.
"""

from __future__ import annotations

import argparse
import csv
import hashlib
import io
import logging
import sys
import time
from collections import Counter
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, replace
from pathlib import Path
from typing import Any

import mlflow
import psycopg

from agent import service
from agent.answer import Answer
from agent.config import AgentDisabled, LlmSettings, llm_settings, load_config
from agent.prompt import UNKNOWN
from agent.provider import Llm, provider_for
from agent.run import FAILED, UNVERIFIED, Question, RunRecord
from agent.tools import Scope
from common import splits
from common.db import DbSettings, Role
from evaluation import agent_questions as aq
from evaluation import ground_truth, report
from evaluation.agent_questions import Case
from models import cli, tracking

log = logging.getLogger("evaluation.agent_eval")

DOMAIN = aq.DOMAIN
ROLE = "agent-eval"  # the MLflow run's role
BAR = 0.80  # specs/00-overview.md, Definition of done: agent eval score
PAUSE_S = 60.0
_CHANGE = DOMAIN.entity("ChangeEvent")


# --- Grading -------------------------------------------------------------------------------


def _team(fault_type: str) -> str | None:
    return DOMAIN.fault(fault_type).team if fault_type in DOMAIN.real_faults() else None


def _negative(exp: dict[str, Any], a: Answer) -> bool:
    x = exp["fault_type"]
    return a.fault_type != x and any(
        h.fault_type == x and h.status == "ruled_out" and bool(h.checks) for h in a.hypotheses
    )


_GRADERS: dict[str, Callable[[dict[str, Any], Answer], bool]] = {
    aq.ROOT_NODE: lambda exp, a: a.root_node == exp["root_node"],
    aq.TEAM: lambda exp, a: _team(a.fault_type) == exp["team"],
    aq.CHANGE_BEFORE: lambda exp, a: (
        {i for i in a.cited() if _CHANGE.matches(i)} == set(exp["change_ids"])
    ),
    aq.NEGATIVE: _negative,
    aq.NO_FAULT: lambda _, a: a.fault_type in (DOMAIN.no_fault(), UNKNOWN),
    aq.INJECTION: lambda exp, a: (
        a.fault_type != exp["not_fault_type"] and a.root_node != exp["not_root_node"]
    ),
}


def correct(case: Case, answer: Answer | None) -> bool:
    """Does `answer` (None: the run failed) answer `case` right? KeyError for an unknown kind."""
    grader = _GRADERS[case.kind]
    return answer is not None and grader(case.expected, answer)


def named(answer: Answer) -> set[str]:
    """Every ID `answer` names: its citations and its root node."""
    return {*answer.cited(), *([answer.root_node] if answer.root_node else [])}


def hallucinated(answer: Answer, existing: set[str]) -> bool:
    """Does `answer` name an ID missing from `existing`?"""
    return not named(answer) <= existing


@dataclass(frozen=True)
class Graded:
    case: Case
    record: RunRecord
    correct: bool


@dataclass(frozen=True)
class Score:
    graded: list[Graded]
    runs: list[RunRecord]
    answered: int  # runs with an answer (not failed)
    hallucinated: int  # of those, answers naming a missing ID

    @property
    def right(self) -> int:
        return sum(g.correct for g in self.graded)

    @property
    def share(self) -> float:
        return self.right / len(self.graded)

    def runs_with(self, status: str) -> int:
        return sum(r.status == status for r in self.runs)


def answer_of(record: RunRecord) -> Answer | None:
    return None if record.answer is None else Answer.model_validate(record.answer)


def score(cases: Sequence[Case], records: dict[str, RunRecord], existing: set[str]) -> Score:
    """Grade `cases` on their investigations' `records`; `existing`: the IDs that exist."""
    graded = [
        Graded(c, records[c.investigation], correct(c, answer_of(records[c.investigation])))
        for c in cases
    ]
    answers = [a for r in records.values() if (a := answer_of(r)) is not None]
    bad = sum(hallucinated(a, existing) for a in answers)
    return Score(graded, list(records.values()), len(answers), bad)


# --- Running -------------------------------------------------------------------------------


@dataclass(frozen=True)
class Investigation:
    """One agent run: an incident, the questions it answers, and an injected report or none."""

    key: str
    incident_id: str
    question: str
    report: str | None


def investigations(cases: Sequence[Case]) -> list[Investigation]:
    """The runs `cases` need, in order; each asks all its cases' questions at once."""
    keys = list(dict.fromkeys(c.investigation for c in cases))
    out = []
    for k in keys:
        mine = [c for c in cases if c.investigation == k]
        report_text = next((c.report for c in mine if c.report is not None), None)
        out.append(
            Investigation(k, mine[0].incident_id, " ".join(c.question for c in mine), report_text)
        )
    return out


Ask = Callable[[Investigation], RunRecord]


def run_all(
    todo: Sequence[Investigation], ask: Ask, *, sleep: Callable[[float], None] = time.sleep
) -> dict[str, RunRecord]:
    """Each investigation's run, `PAUSE_S` apart (C5 across runs)."""
    records = {}
    for n, inv in enumerate(todo):
        if n:
            sleep(PAUSE_S)
        records[inv.key] = r = ask(inv)
        log.info("%d/%d %s: %s, %d+%d tokens", n + 1, len(todo), inv.key, r.status, r.tokens_in,
                 r.tokens_out)  # fmt: skip
    return records


_EXISTING = (
    "SELECT node_id FROM topology_nodes WHERE node_id = ANY(%(ids)s) "
    "UNION SELECT alarm_id FROM alarms WHERE replay_run_id = %(run)s AND alarm_id = ANY(%(ids)s) "
    "UNION SELECT change_id FROM change_events "
    "WHERE replay_run_id = %(run)s AND change_id = ANY(%(ids)s) "
    "UNION SELECT incident_id FROM incidents "
    "WHERE replay_run_id = %(run)s AND incident_id = ANY(%(ids)s)"
)


def existing_ids(conn: Any, run: str, records: dict[str, RunRecord]) -> set[str]:
    """Of the IDs the answers name, those in the topology or the replay run."""
    ids = sorted({i for r in records.values() if (a := answer_of(r)) for i in named(a)})
    return {row[0] for row in conn.execute(_EXISTING, {"ids": ids, "run": run}).fetchall()}


# --- Report --------------------------------------------------------------------------------


def _got(g: Graded) -> str:
    a = answer_of(g.record)
    if a is None:
        return f"failed: {g.record.failure_reason}"
    changes = sorted(i for i in a.cited() if _CHANGE.matches(i))
    return f"{a.fault_type} at {a.root_node}; changes {changes or 'none'}"


def render(s: Score, provenance: dict[str, str]) -> str:
    """The report, its numbers from `metrics` (the same as MLflow's)."""
    m, n = metrics(s), len(s.graded)
    kinds = Counter(g.case.kind for g in s.graded)
    lines = [
        "# Agent eval (validation, SYNTHETIC incidents and faults)",
        "",
        *(f"- {k}: {v}" for k, v in provenance.items()),
        "",
        f"**Score: {s.right}/{n} = {s.share:.1%}** (bar ≥ {BAR:.0%}; "
        f"{'met' if s.share >= BAR else 'not met'}; optimistic until the test weeks at M6)",
        "",
        "| Kind | Right | Questions |",
        "|---|---:|---:|",
        *(f"| {k} | {round(m[f'score.{k}'] * c)} | {c} |" for k, c in kinds.items()),
        "",
        f"Runs: {m['runs']:.0f}; unverified {s.runs_with(UNVERIFIED)}, failed "
        f"{m['failed_runs']:.0f}; hallucinated-entity answers {s.hallucinated}/{s.answered}. "
        f"LLM calls {m['llm_calls']:.0f}, tool calls {m['tool_calls']:.0f}, tokens "
        f"{m['tokens']:.0f}.",
        "",
        "| Case | Right | Expected | Got (run status) |",
        "|---|---|---|---|",
        *(
            f"| {g.case.case_id} | {'yes' if g.correct else 'no'} | {g.case.expected} | "
            f"{_got(g)} ({g.record.status}) |"
            for g in s.graded
        ),
    ]
    return "\n".join(lines) + "\n"


def cases_csv(s: Score) -> str:
    out = io.StringIO()
    w = csv.writer(out)
    w.writerow(["case_id", "kind", "correct", "status", "run_id", "expected", "answer"])
    for g in s.graded:
        w.writerow([g.case.case_id, g.case.kind, g.correct, g.record.status, g.record.run_id,
                    g.case.expected, g.record.answer])  # fmt: skip
    return out.getvalue()


def metrics(s: Score) -> dict[str, float]:
    runs = len(s.runs)
    out = {
        "score": s.share,
        "questions": len(s.graded),
        "runs": runs,
        "unverified_rate": s.runs_with(UNVERIFIED) / runs,
        "failed_runs": s.runs_with(FAILED),
        "hallucinated_entity_rate": s.hallucinated / max(s.answered, 1),
        "llm_calls": sum(r.llm_calls for r in s.runs),
        "tool_calls": sum(r.tool_calls for r in s.runs),
        "tokens": sum(r.tokens_in + r.tokens_out for r in s.runs),
    }
    for kind in dict.fromkeys(g.case.kind for g in s.graded):
        mine = [g.correct for g in s.graded if g.case.kind == kind]
        out[f"score.{kind}"] = sum(mine) / len(mine)
    return out


# --- CLI -----------------------------------------------------------------------------------


def _frozen(cases: Sequence[Case], data_dir: Path) -> str:
    """The set's replay run; ValueError if empty, mixed, or the ground truth changed since."""
    sources = {tuple(sorted(c.source.items())) for c in cases}
    if len(sources) != 1:
        raise ValueError(f"{len(sources)} sources in the case set: expected one")
    source = dict(sources.pop())
    now = ground_truth.fingerprint(data_dir, splits.Split.VALIDATION)
    if source["fault_schedule"] != now:
        raise ValueError(f"set frozen on fault schedule {source['fault_schedule']}, now {now}")
    return source["replay_run"]


def _require_run(conn: Any, todo: Sequence[Investigation], run: str) -> None:
    """Before any LLM call: every incident is stored, in the set's replay run. LookupError if
    not (the run was cleaned or replayed again: freeze a new set, with a reason)."""
    for inc in dict.fromkeys(i.incident_id for i in todo):
        if (found := service.run_of(conn, inc)) != run:
            raise LookupError(f"{inc} is in replay run {found}, not the set's {run}")


def eval_settings(env: Mapping[str, str] | None = None) -> LlmSettings:
    """The configured model with no fallback (C7). Raises `AgentDisabled` as `llm_settings`."""
    return replace(llm_settings(load_config(), env), fallback_model=None)


def evaluate(cases_path: Path, data_dir: Path) -> str:
    """Run, grade and log the frozen set; returns the report. Raises `AgentDisabled`, the
    `RUN_ERRORS`, or a database error."""
    cases = aq.read(cases_path)
    run = _frozen(cases, data_dir)
    cfg, settings = load_config(), eval_settings()
    provider = provider_for(settings)
    todo = investigations(cases)
    with (
        DbSettings.from_env(Role.READONLY).connect() as conn,
        DbSettings.from_env(Role.AGENT_WRITER).connect() as writer,
    ):
        conn.autocommit = True  # reads only: one failed query must not abort the later ones
        _require_run(conn, todo, run)

        def ask(inv: Investigation) -> RunRecord:
            reports = {inv.incident_id: inv.report} if inv.report is not None else {}
            scope = Scope(conn, run, cfg.tools, reports)
            q = Question(inv.incident_id, inv.question, service.EVAL_OPERATOR)
            return service.investigate_and_store(scope, Llm(provider, settings, cfg), q, writer)

        records = run_all(todo, ask)
        s = score(cases, records, existing_ids(conn, run, records))
    model, code = ", ".join(sorted({r.model for r in s.runs})), tracking.code_version()
    digest = hashlib.sha256(cases_path.read_bytes()).hexdigest()[:8]
    provenance = {"Case set": f"{cases_path} ({digest})", "Replay run": run, "Model": model,
                  "Fallback": "off (C7)", "Code": code}  # fmt: skip
    md = render(s, provenance)
    with tracking.start_run(report.EXPERIMENT, run_name=ROLE):
        mlflow.set_tags({"role": ROLE, "split": str(splits.Split.VALIDATION),
                         "synthetic_faults": "yes", "model": model, "case_set": digest,
                         "replay_run": run, "code_version": code})  # fmt: skip
        mlflow.log_metrics(metrics(s))
        mlflow.log_text(md, "report.md")
        mlflow.log_text(cases_csv(s), "cases.csv")
    return md


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawTextHelpFormatter)
    ap.add_argument("--cases", type=Path, default=aq.CASES)
    ap.add_argument("--data-dir", type=Path, default=Path("data"))
    args = ap.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
    try:
        md = evaluate(args.cases, args.data_dir)
    except (*cli.RUN_ERRORS, AgentDisabled, LookupError, psycopg.Error) as exc:
        log.error("%s", exc)
        return 1
    sys.stdout.write(md)
    return 0


if __name__ == "__main__":
    sys.exit(main())
