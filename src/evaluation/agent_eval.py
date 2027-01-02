"""The agent eval: the frozen question set, run once, graded in code (milestone 5, step D;
specs/09-evals.md "Agent eval design"; guardrail C7).

    make agent-eval
    make agent-eval ARGS="--cases evals/cases/agent/test.jsonl --final-eval"   # M6, once

Each investigation of a frozen set (`agent_questions`; default the validation set), in its
incident's replay run, is one agent run through the console's own core
(`agent.service.investigate_and_store`: same tools, prompt, caps, answer check and storage), asked
by `service.EVAL_OPERATOR` (the console never shows these runs as drafts) on the configured model
(C7: one model is measured). Runs are `PAUSE_S` apart, so one run's per-
minute tokens are spent before the next starts (each run has its own limiter, C5). Never in CI: it
calls the LLM (C7). Refused if the ground truth changed since the set was frozen; a test-week set
only with `--final-eval` (Rule 7, exit 2).

Grading is exact and deterministic (no LLM judge): IDs and enums match or not, a change-event
question compares the cited change event IDs with the expected set, leaving out the change events
after onset that a set lists (`after_onset_ids`: the test set on, M6; the validation set has none
and is graded as recorded). A failed run gets every one of its questions wrong. Also reported, not
bars: the unverified rate (runs whose answer failed the code check after the retry) and the
hallucinated-entity rate (answers citing an ID that does not exist). One MLflow run in
`detector-evaluation` (`report.md`, `cases.csv`), tagged with the set's split. The incidents and
faults are SYNTHETIC; validation numbers are optimistic.
"""

from __future__ import annotations

import argparse
import csv
import io
import logging
import sys
import time
from collections import Counter, defaultdict
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import mlflow
import psycopg

from agent import service, tracing
from agent.answer import Answer
from agent.config import AgentDisabled, llm_settings, load_config
from agent.prompt import UNKNOWN
from agent.provider import Llm, provider_for
from agent.run import FAILED, UNVERIFIED, Question, RunRecord
from agent.tools import Scope
from common import splits
from common.db import DbSettings, Role
from evaluation import agent_questions as aq
from evaluation import final_eval as fe
from evaluation import ground_truth, report
from evaluation.agent_questions import Case
from models import cli
from producer.integrity import sha256_file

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
        {i for i in a.cited() if _CHANGE.matches(i)} - set(exp.get("after_onset_ids", ()))
        == set(exp["change_ids"])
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


def score(
    cases: Sequence[Case], records: dict[str, RunRecord], existing: Mapping[str, set[str]]
) -> Score:
    """Grade `cases` on their investigations' `records`; `existing`: per investigation, the IDs
    that exist in its own replay run (`existing_in_runs`)."""
    graded = [
        Graded(c, records[c.investigation], correct(c, answer_of(records[c.investigation])))
        for c in cases
    ]
    answers = {k: a for k, r in records.items() if (a := answer_of(r)) is not None}
    bad = sum(hallucinated(a, existing[k]) for k, a in answers.items())
    return Score(graded, list(records.values()), len(answers), bad)


# --- Running -------------------------------------------------------------------------------


@dataclass(frozen=True)
class Investigation:
    """One agent run: an incident, the questions it answers, and an injected report or none."""

    key: str
    incident_id: str
    run: str  # the incident's replay run
    question: str
    report: str | None


def investigations(cases: Sequence[Case]) -> list[Investigation]:
    """The runs `cases` need, in order; each asks all its cases' questions at once."""
    keys = list(dict.fromkeys(c.investigation for c in cases))
    out = []
    for k in keys:
        mine = [c for c in cases if c.investigation == k]
        report_text = next((c.report for c in mine if c.report is not None), None)
        first = mine[0]
        question = " ".join(c.question for c in mine)
        out.append(
            Investigation(k, first.incident_id, first.source["replay_run"], question, report_text)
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


# Every kind of ID an answer may cite (`agent.answer`): topology nodes and links (milestone 10),
# and the run's alarms, change events, power events (milestone 11) and incidents.
_EXISTING = (
    "SELECT node_id FROM topology_nodes WHERE node_id = ANY(%(ids)s) "
    "UNION SELECT link_id FROM topology_links WHERE link_id = ANY(%(ids)s) "
    "UNION SELECT alarm_id FROM alarms WHERE replay_run_id = %(run)s AND alarm_id = ANY(%(ids)s) "
    "UNION SELECT event_id FROM power_events "
    "WHERE replay_run_id = %(run)s AND event_id = ANY(%(ids)s) "
    "UNION SELECT change_id FROM change_events "
    "WHERE replay_run_id = %(run)s AND change_id = ANY(%(ids)s) "
    "UNION SELECT incident_id FROM incidents "
    "WHERE replay_run_id = %(run)s AND incident_id = ANY(%(ids)s)"
)


def existing_ids(conn: Any, run: str, records: Sequence[RunRecord]) -> set[str]:
    """Of the IDs the answers name, those in the topology or the replay run."""
    ids = sorted({i for r in records if (a := answer_of(r)) for i in named(a)})
    return {row[0] for row in conn.execute(_EXISTING, {"ids": ids, "run": run}).fetchall()}


def existing_in_runs(
    conn: Any, todo: Sequence[Investigation], records: dict[str, RunRecord]
) -> dict[str, set[str]]:
    """Per investigation key, `existing_ids` in its own replay run: an ID that exists only in
    another run is still hallucinated."""
    runs: dict[str, list[Investigation]] = defaultdict(list)
    for inv in todo:
        runs[inv.run].append(inv)
    out: dict[str, set[str]] = {}
    for run, mine in runs.items():
        found = existing_ids(conn, run, [records[i.key] for i in mine])
        out.update({i.key: found for i in mine})
    return out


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
        f"# Agent eval ({provenance.get('Split', 'validation')}, SYNTHETIC incidents and faults)",
        "",
        *(f"- {k}: {v}" for k, v in provenance.items()),
        "",
        f"**Score: {s.right}/{n} = {s.share:.1%}** (bar ≥ {BAR:.0%}; "
        f"{'met' if s.share >= BAR else 'not met'})",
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


def case_set_id(path: Path) -> str:
    """What a run's `case_set` tag names the set at `path` by."""
    return sha256_file(path)[:8]


def source_of(cases: Sequence[Case]) -> dict[str, str]:
    """The set's one source, its incidents' replay runs aside. ValueError if empty or mixed."""
    sources = {tuple(sorted((k, v) for k, v in c.source.items() if k != "replay_run"))
               for c in cases}  # fmt: skip
    if len(sources) != 1:
        raise ValueError(f"{len(sources)} sources in the case set: expected one")
    return dict(sources.pop())


def split_of(source: Mapping[str, str]) -> splits.Split:
    """The split of a set with this `source` (frozen without one: validation)."""
    return splits.Split(source.get("split", splits.Split.VALIDATION))


def _frozen(cases: Sequence[Case], data_dir: Path, *, final_eval: bool) -> splits.Split:
    """The set's split. ValueError as `source_of`, or if the ground truth changed since;
    RefusedError for a test-week set without `final_eval` (Rule 7)."""
    source = source_of(cases)
    split = split_of(source)
    if split is splits.Split.TEST and not final_eval:
        raise cli.RefusedError("a test-week set runs only with --final-eval (Rule 7)")
    now = ground_truth.fingerprint(data_dir, split)
    if source["fault_schedule"] != now:
        raise ValueError(f"set frozen on fault schedule {source['fault_schedule']}, now {now}")
    return split


def require_run(conn: Any, todo: Sequence[Investigation]) -> None:
    """Before any LLM call: every incident is stored, in its case's replay run. LookupError if
    not (the run was cleaned or replayed again: freeze a new set, with a reason)."""
    for inv in todo:
        if (found := service.run_of(conn, inv.incident_id)) != inv.run:
            raise LookupError(
                f"{inv.incident_id} is in replay run {found}, not the set's {inv.run}"
            )


def evaluate(
    cases_path: Path, data_dir: Path, *, final_eval: bool = False, rerun: str | None = None
) -> str:
    """Run, grade and log the frozen set; returns the report. Raises `AgentDisabled`, the
    `RUN_ERRORS`, `RefusedError` (`_frozen`, `final_eval.once`: a test-week set runs once from
    a clean commit), or a database error."""
    cases = aq.read(cases_path)
    split = _frozen(cases, data_dir, final_eval=final_eval)
    cfg = load_config()
    settings = llm_settings(cfg)
    provider = provider_for(settings)
    todo = investigations(cases)
    with (
        DbSettings.from_env(Role.READONLY).connect() as conn,
        DbSettings.from_env(Role.AGENT_WRITER).connect() as writer,
    ):
        conn.autocommit = True  # reads only: one failed query must not abort the later ones
        require_run(conn, todo)

        def ask(inv: Investigation) -> RunRecord:
            reports = {inv.incident_id: inv.report} if inv.report is not None else {}
            scope = Scope(conn, inv.run, cfg.tools, reports)
            q = Question(inv.incident_id, inv.question, service.EVAL_OPERATOR)
            return service.investigate_and_store(scope, Llm(provider, settings, cfg), q, writer)

        with fe.once(split, experiment=report.EXPERIMENT, role=ROLE, final_eval=final_eval,
                     rerun=rerun) as code:  # fmt: skip
            records = run_all(todo, ask)
            s = score(cases, records, existing_in_runs(conn, todo, records))
            model = ", ".join(sorted({r.model for r in s.runs}))
            digest = case_set_id(cases_path)
            runs = ", ".join(dict.fromkeys(inv.run for inv in todo))
            provenance = {"Split": str(split), "Case set": f"{cases_path} ({digest})",
                          "Replay runs": runs, "Model": model, "Code": code}  # fmt: skip
            md = render(s, provenance)
            mlflow.set_tags({"synthetic_faults": "yes", "model": model, "case_set": digest,
                             "replay_run": runs})  # fmt: skip
            mlflow.log_metrics(metrics(s))
            mlflow.log_text(md, "report.md")
            mlflow.log_text(cases_csv(s), "cases.csv")
    return md


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawTextHelpFormatter)
    ap.add_argument("--cases", type=Path, default=aq.CASES)
    ap.add_argument("--data-dir", type=Path, default=Path("data"))
    ap.add_argument("--final-eval", action="store_true", help="allow a test-week set (Rule 7)")
    ap.add_argument("--rerun", metavar="REASON", help="run a test-week set again, with a reason")
    args = ap.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
    tracing.start()
    try:
        md = evaluate(args.cases, args.data_dir, final_eval=args.final_eval, rerun=args.rerun)
    except cli.RefusedError as exc:
        log.error("refused: %s", exc)
        return cli.REFUSED
    except (*cli.RUN_ERRORS, AgentDisabled, LookupError, psycopg.Error) as exc:
        log.error("%s", exc)
        return 1
    sys.stdout.write(md)
    return 0


if __name__ == "__main__":
    sys.exit(main())
