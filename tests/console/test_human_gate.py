"""The human gate's static checks (milestone 4, step 7; specs/07-human-gate.md, guardrails S4,
A1, A5), each shown to fail on a planted violation.

- S4: in the schema files, the console's role writes only incident status, the human fields and
  new audit rows; the agent runner's role only inserts agent runs and steps (M5); `readonly`
  (Grafana, the agent's tools) and PUBLIC write nothing. The running
  database's grants are checked by `tests/integration/test_human_gate_schema.py`.
- One write path (A1's console half, A5): no console module but `console.actions` holds a write
  statement, so nothing else the console draws (the agent's draft slot included) can change an
  incident. That only `console.app` reaches `console.actions` is an import-boundary rule
  (`tests/test_import_boundaries.py`).
"""

from __future__ import annotations

import ast
import re
from dataclasses import dataclass
from pathlib import Path

import console
from common.db import Role
from tests.factories import DB_DIR
from tests.test_db_migrations import statements

_I = re.IGNORECASE | re.DOTALL
READS = {"SELECT", "USAGE"}
# The console's only writes (infra/db/008_human_gate.sql): DB columns, not domain names.
CONSOLE_WRITES = {
    ("incidents", "UPDATE"): {"status", "human_decision_by", "human_correction"},
    ("incident_audit", "INSERT"): {
        "incident_id", "actor", "action", "from_status", "to_status", "details",
    },
}  # fmt: skip
# The agent's only writes, all inserts: new runs and their steps (infra/db/011_agent.sql), queue
# requests, their state events and the worker's heartbeats (012_agent_queue.sql).
AGENT_TABLES = (
    "agent_runs", "agent_steps", "agent_requests", "agent_request_events",
    "agent_worker_heartbeats",
)  # fmt: skip
AGENT_WRITES = {(table, "INSERT") for table in AGENT_TABLES}
READ_ONLY = {Role.READONLY.value, "public"}
# The pipeline never takes a human decision (Rule 4): not these columns, not the audit trail.
HUMAN_FIELDS = CONSOLE_WRITES[("incidents", "UPDATE")]


@dataclass(frozen=True)
class Grant:
    role: str
    table: str
    privilege: str
    columns: frozenset[str] | None  # None: the whole table


def grants(sql: str) -> list[Grant]:
    """Every privilege a GRANT statement in `sql` gives, per role and table (default
    privileges included)."""
    out = []
    for st in statements(sql):
        st = re.sub(r"\s+WITH\s+(GRANT|ADMIN)\s+OPTION\b|\"", "", st, flags=_I)
        m = re.search(r"\bGRANT\s+(.+?)(?:\s+ON\s+(?:TABLE\s+)?(.+?))?\s+TO\s+(.+)$", st, _I)
        if m is None:
            continue
        privs, tables, roles = m.groups()
        if tables is None:  # role membership: every privilege of the granted roles
            privs, tables = "MEMBERSHIP", privs
        for priv, cols in re.findall(r"(\w+)\s*(?:\(([^)]*)\))?", privs):
            columns = frozenset(c.strip() for c in cols.split(",")) if cols else None
            out.extend(
                Grant(role.strip().lower(), table.strip(), priv.upper(), columns)
                for role in roles.split(",")
                for table in tables.split(",")
            )
    return out


def s4_violations(given: list[Grant]) -> list[str]:
    found = []
    for g in given:
        if g.privilege in READS:
            continue
        if g.role in READ_ONLY:
            found.append(f"{g.role} gets {g.privilege} on {g.table}")
        elif g.role == Role.CONSOLE_WRITER:
            allowed = CONSOLE_WRITES.get((g.table, g.privilege))
            if allowed is None or g.columns is None or not g.columns <= allowed:
                cols = "all columns" if g.columns is None else ", ".join(sorted(g.columns))
                found.append(f"console_writer gets {g.privilege} ({cols}) on {g.table}")
        elif g.role == Role.AGENT_WRITER and (g.table, g.privilege) not in AGENT_WRITES:
            found.append(f"agent_writer gets {g.privilege} on {g.table}")
        elif g.role == Role.PIPELINE_WRITER and (
            g.table == "incident_audit"
            or (g.table == "incidents" and (g.columns is None or g.columns & HUMAN_FIELDS))
        ):
            found.append(f"pipeline_writer gets {g.privilege} on {g.table} (a human decision)")
    return found


def _schema() -> str:
    return "\n".join(p.read_text(encoding="utf-8") for p in sorted(DB_DIR.glob("*.sql")))


def test_the_schema_gives_the_console_status_human_fields_and_audit_rows_only() -> None:
    schema = grants(_schema())
    assert s4_violations(schema) == []
    writes = {(g.table, g.privilege) for g in schema if g.role == Role.CONSOLE_WRITER}
    assert set(CONSOLE_WRITES) <= writes  # the parser sees the real grants
    agent = {(g.table, g.privilege) for g in schema if g.role == Role.AGENT_WRITER}
    assert {w for w in agent if w[1] not in READS} == AGENT_WRITES


def test_planted_grants_are_caught() -> None:
    planted = """
    GRANT UPDATE (status, fault_category) ON incidents TO console_writer;  -- a label
    GRANT UPDATE ON incidents TO console_writer;                            -- every column
    GRANT ALL ON incident_audit TO console_writer;
    GRANT DELETE ON incident_audit TO console_writer;
    GRANT INSERT ON incidents, alarms TO readonly;
    ALTER DEFAULT PRIVILEGES IN SCHEMA public GRANT INSERT ON TABLES TO readonly;
    GRANT UPDATE (status) ON incidents TO PUBLIC;
    GRANT INSERT ON TABLE incident_audit TO "readonly" WITH GRANT OPTION;
    GRANT console_writer TO readonly;                                       -- membership
    GRANT UPDATE (settled, status) ON incidents TO pipeline_writer;
    GRANT INSERT ON incident_audit TO pipeline_writer;
    GRANT UPDATE ON agent_runs TO agent_writer;                             -- a rewrite
    GRANT INSERT ON incidents TO agent_writer;
    GRANT SELECT ON incidents TO console_writer, readonly;                  -- fine
    GRANT INSERT ON agent_steps TO agent_writer;                            -- fine
    GRANT UPDATE (settled) ON incidents TO pipeline_writer;                 -- fine
    """
    assert s4_violations(grants(planted)) == [
        "console_writer gets UPDATE (fault_category, status) on incidents",
        "console_writer gets UPDATE (all columns) on incidents",
        "console_writer gets ALL (all columns) on incident_audit",
        "console_writer gets DELETE (all columns) on incident_audit",
        "readonly gets INSERT on incidents",
        "readonly gets INSERT on alarms",
        "readonly gets INSERT on TABLES",
        "public gets UPDATE on incidents",
        "readonly gets INSERT on incident_audit",
        "readonly gets MEMBERSHIP on console_writer",
        "pipeline_writer gets UPDATE on incidents (a human decision)",
        "pipeline_writer gets INSERT on incident_audit (a human decision)",
        "agent_writer gets UPDATE on agent_runs",
        "agent_writer gets INSERT on incidents",
    ]


# An upper-case write keyword anywhere (also a `psycopg.sql` template or an f-string's part),
# or a whole write statement in any case.
_WRITE = re.compile(
    r"\b(INSERT|UPDATE|DELETE|TRUNCATE)\b"
    r"|(?i:\b(insert\s+into|update\s+\S+\s+set|delete\s+from|truncate)\b)",
    re.DOTALL,
)
WRITE_PATH = "actions.py"


def _writes(node: ast.AST) -> bool:
    if isinstance(node, ast.Constant):
        return isinstance(node.value, str) and _WRITE.search(node.value) is not None
    if isinstance(node, ast.JoinedStr):  # an f-string: its text with each value as a name
        text = "".join(v.value if isinstance(v, ast.Constant) else "x" for v in node.values)
        return _WRITE.search(text) is not None
    if isinstance(node, ast.Call):
        name = getattr(node.func, "id", None) or getattr(node.func, "attr", None)
        return name == "insert_into"
    return False


def writes_outside_actions(package: Path, *write_paths: str) -> list[str]:
    """Modules of `package` other than `write_paths` (default: the console's `actions.py`) that
    hold a SQL write or build an INSERT (`common.db.insert_into`): the first one per module, as
    `file:line`."""
    allowed = write_paths or (WRITE_PATH,)
    found = []
    for path in sorted(package.glob("*.py")):
        if path.name in allowed:
            continue
        tree = ast.parse(path.read_text(encoding="utf-8"))
        hit = next((n for n in ast.walk(tree) if _writes(n)), None)
        if hit is not None:
            found.append(f"{path.name}:{getattr(hit, 'lineno', 0)}")
    return found


def test_only_the_actions_module_writes() -> None:
    assert writes_outside_actions(Path(console.__file__).parent) == []


def test_planted_writes_are_caught(tmp_path: Path) -> None:
    (tmp_path / WRITE_PATH).write_text('SQL = "UPDATE incidents SET status = %s"\n')  # allowed
    (tmp_path / "draft.py").write_text(
        'def save(conn, text):\n    conn.execute("update incidents set root_node_id = %s", text)\n'
    )
    (tmp_path / "notes.py").write_text(
        "from common import db\nAUDIT = db.insert_into('incident_audit', ('actor',))\n"
    )
    (tmp_path / "queries.py").write_text('Q = "SELECT status FROM incidents"\n')
    (tmp_path / "composed.py").write_text(
        'from psycopg import sql\nQ = sql.SQL("UPDATE {} SET status = %s")\n'
    )
    (tmp_path / "fstring.py").write_text('T = "incidents"\nQ = f"update {T} set status = 1"\n')
    assert writes_outside_actions(tmp_path) == [
        "composed.py:2",
        "draft.py:2",
        "fstring.py:2",
        "notes.py:2",
    ]
