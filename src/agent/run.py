"""One investigation (milestone 5, step B; specs/06-ops-agent.md §1, §5; guardrails C4, C6).

`investigate` asks the model about one incident and lets it call the read-only tools one at a
time until it answers:
- a failed tool call or rejected parameters come back to the model as a structured observation,
  count against the tool-call cap (C4) and are traced; never a crash, never dropped;
- the final answer is checked in code (`answer.problems`); one retry with the problems, then it
  is verified (`answered`) or `unverified`;
- at the C4 cap with no conclusion the answer is `unknown`, unverified, citing the
  `check_signature` results it did complete;
- when the provider fails (retries used up) or a C3 cap is reached, the run is
  `failed` with the reason: the incident shows "no draft yet".
Every LLM call and tool call is a `Step` of the run's trace (C6). `store` inserts the run and its
trace as `agent_writer` in one transaction; nothing here can change an incident (A5).
"""

from __future__ import annotations

import json
import uuid
from dataclasses import asdict, dataclass, field
from datetime import datetime
from typing import Any

from psycopg.types.json import Jsonb

from agent import answer as ans
from agent import prompt, tools, tracing
from agent.provider import Attempt, CallFailed, Llm, Reply
from agent.tools import Observation, Scope
from common.db import insert_into

ANSWERED, UNVERIFIED, FAILED = "answered", "unverified", "failed"  # `agent_runs.status`


@dataclass(frozen=True)
class Step:
    """One row of `agent_steps`: an LLM call (`model`, `outcome`, tokens, `reasoning`) or a tool
    call (`tool`, `params`, `result` or `error`)."""

    step: int
    kind: str  # "llm" | "tool"
    at: datetime
    model: str | None = None
    outcome: str | None = None
    tokens_in: int | None = None
    tokens_out: int | None = None
    reasoning: str | None = None
    tool: str | None = None
    params: dict[str, Any] | None = None
    result: dict[str, Any] | None = None
    error: str | None = None


@dataclass
class RunRecord:
    """One row of `agent_runs` and its trace."""

    run_id: uuid.UUID
    incident_id: str
    question: str
    operator: str
    provider: str
    model: str
    started_at: datetime
    finished_at: datetime | None = None
    status: str = FAILED
    answer: dict[str, Any] | None = None
    check_errors: list[str] = field(default_factory=list)
    failure_reason: str | None = None
    llm_calls: int = 0
    tool_calls: int = 0
    tokens_in: int = 0
    tokens_out: int = 0
    steps: list[Step] = field(default_factory=list)


@dataclass(frozen=True)
class Question:
    incident_id: str
    text: str
    operator: str  # the logged-in operator who asked


class _Investigation:
    def __init__(self, scope: Scope, llm: Llm, q: Question, max_tool_calls: int) -> None:
        self.scope, self.llm, self.q, self.max_tool_calls = scope, llm, q, max_tool_calls
        self.messages: list[dict[str, Any]] = [
            {"role": "system", "content": prompt.system_prompt()},
            {"role": "user", "content": prompt.question_message(q.incident_id, q.text)},
        ]
        self.observations: list[Observation] = []
        self.specs = [t.spec() for t in tools.TOOLS.values()]
        self.record = RunRecord(
            uuid.uuid4(),
            q.incident_id,
            q.text,
            q.operator,
            llm.provider_name,
            llm.model,
            started_at=llm.now(),
        )

    def _trace(self, **fields: Any) -> None:
        self.record.steps.append(Step(step=len(self.record.steps) + 1, **fields))

    def _ask(self) -> Reply:
        try:
            reply, attempts = self.llm.complete(self.messages, self.specs)
        except CallFailed as exc:
            self._trace_calls(exc.attempts)
            raise
        self._trace_calls(attempts)
        return reply

    def _trace_calls(self, attempts: list[Attempt]) -> None:
        for a in attempts:
            self._trace(
                kind="llm",
                at=a.at,
                model=a.model,
                outcome=a.outcome,
                tokens_in=a.tokens_in,
                tokens_out=a.tokens_out,
                reasoning=a.reasoning,
            )

    def _use_tools(self, reply: Reply) -> bool:
        """Run the reply's tool calls; False once the C4 cap stops one."""
        self.messages.append(
            {
                "role": "assistant",
                "content": reply.text or "",
                "tool_calls": [
                    {
                        "id": c.call_id,
                        "type": "function",
                        "function": {"name": c.name, "arguments": c.arguments},
                    }
                    for c in reply.tool_calls
                ],
            }
        )
        for c in reply.tool_calls:
            if self.record.tool_calls >= self.max_tool_calls:
                return False
            self.record.tool_calls += 1
            with tracing.tool_span(c.name, c.arguments) as span:
                obs = self._call(c.name, c.arguments)
                tracing.set_output(span, obs.content())
            self.observations.append(obs)
            self._trace(
                kind="tool",
                at=self.llm.now(),
                tool=obs.tool,
                params=obs.params,
                result=obs.result,
                error=obs.error,
            )
            self.messages.append(
                {"role": "tool", "tool_call_id": c.call_id, "content": obs.content()}
            )
        return True

    def _call(self, name: str, arguments: str) -> Observation:
        try:
            args = json.loads(arguments or "{}")
        except json.JSONDecodeError:
            return Observation(name, {"arguments": arguments}, error="arguments are not JSON")
        if not isinstance(args, dict):
            return Observation(name, {"arguments": arguments}, error="arguments are not an object")
        return tools.call(self.scope, name, args)

    def _checked(self, reply: Reply) -> tuple[ans.Answer | None, list[str]]:
        try:
            answer = ans.parse(reply.text)
        except ValueError as exc:
            return None, [str(exc)]
        return answer, ans.problems(answer, self.scope, self.q.incident_id, self.observations)

    def _at_cap(self) -> ans.Answer:
        results = ans.signature_results(self.observations, self.q.incident_id)
        return ans.Answer(
            answer=f"Stopped at the tool-call limit ({self.max_tool_calls}) with no conclusion; "
            "the signature checks completed are listed.",
            fault_type=prompt.UNKNOWN,
            hypotheses=[
                ans.Hypothesis(
                    fault_type=f,
                    status="supported" if ok else "ruled_out",
                    checks=[
                        ans.Check(
                            predicate="check_signature", value=ok, citation=self.q.incident_id
                        )
                    ],
                )
                for f, ok in results.items()
            ],
            citations=[self.q.incident_id],
        )

    def run(self) -> RunRecord:
        retried = False
        while True:
            reply = self._ask()
            if reply.tool_calls:
                if not self._use_tools(reply):
                    cap = f"tool-call cap ({self.max_tool_calls}) reached with no conclusion"
                    return self._finish(UNVERIFIED, self._at_cap(), [cap])
                continue
            answer, problems = self._checked(reply)
            if problems and not retried:
                retried = True
                self.messages += [
                    {"role": "assistant", "content": reply.text or ""},
                    {
                        "role": "user",
                        "content": "Your answer failed these checks:\n- "
                        + "\n- ".join(problems)
                        + "\nFix them and reply with the JSON only.",
                    },
                ]
                continue
            if answer is None:
                answer = ans.Answer(
                    answer="The model gave no answer in the required format.",
                    fault_type=prompt.UNKNOWN,
                )
            return self._finish(UNVERIFIED if problems else ANSWERED, answer, problems)

    def _finish(self, status: str, answer: ans.Answer | None, problems: list[str]) -> RunRecord:
        r = self.record
        r.status, r.check_errors = status, problems
        r.answer = None if answer is None else answer.model_dump(mode="json")
        r.model = self.llm.model
        r.llm_calls, r.tokens_in, r.tokens_out = (
            self.llm.calls,
            self.llm.tokens_in,
            self.llm.tokens_out,
        )
        r.finished_at = self.llm.now()
        return r


def investigate(scope: Scope, llm: Llm, question: Question, *, max_tool_calls: int) -> RunRecord:
    """Investigate `question` about its incident (in `scope`'s run) with `llm`. Never raises for a
    provider failure or a cap: the record says why it failed."""
    inv = _Investigation(scope, llm, question, max_tool_calls)
    with tracing.run_span(str(inv.record.run_id), question.incident_id, question.text) as span:
        try:
            record = inv.run()
        except CallFailed as exc:
            inv.record.failure_reason = exc.reason
            record = inv._finish(FAILED, None, [])
        tracing.set_output(span, record.status)
        span.set_attributes(
            {"agent.llm_calls": record.llm_calls, "agent.tool_calls": record.tool_calls}
        )
    return record


_RUN_COLUMNS = (
    "run_id",
    "incident_id",
    "question",
    "operator",
    "provider",
    "model",
    "started_at",
    "finished_at",
    "status",
    "answer",
    "check_errors",
    "failure_reason",
    "llm_calls",
    "tool_calls",
    "tokens_in",
    "tokens_out",
)
_STEP_COLUMNS = (
    "step",
    "kind",
    "at",
    "model",
    "outcome",
    "tokens_in",
    "tokens_out",
    "reasoning",
    "tool",
    "params",
    "result",
    "error",
)


def _db(v: Any) -> Any:
    return Jsonb(v) if isinstance(v, dict) else v


def store(conn: Any, record: RunRecord) -> None:
    """Insert the run and its trace (an `agent_writer` connection), in one transaction."""
    row = asdict(record)
    with conn.transaction():
        conn.execute(insert_into("agent_runs", _RUN_COLUMNS), [_db(row[c]) for c in _RUN_COLUMNS])
        for step in record.steps:
            values = asdict(step)
            conn.execute(
                insert_into("agent_steps", ("run_id", *_STEP_COLUMNS)),
                [record.run_id, *(_db(values[c]) for c in _STEP_COLUMNS)],
            )
