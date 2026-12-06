"""Shared console test doubles: a connection holding one incident (`actions.act` takes it as
`console_writer`; the pages' `Store` as `readonly`)."""

from __future__ import annotations

from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import dataclass, field
from typing import Any

import pytest

from common.domain import load_domain
from console import actions

DOMAIN = load_domain()


def node(level: str, n: int = 1) -> str:
    """Node `n` of topology `level` (a cell: sector 1 of site `n`)."""
    e = DOMAIN.entity(level)
    return e.make_id(**({"site": n, "sector": 1} if "{site}" in e.id_template else {"n": n}))


# One valid node ID per topology level (`entities.yaml` ID formats), core first: a chain.
NODE = {e.name: node(e.name) for e in DOMAIN.topology_types()}


CELL = NODE[DOMAIN.topology_types()[-1].name]


@dataclass
class Result:
    row: tuple[Any, ...] | None = None
    rowcount: int = 1

    def fetchone(self) -> tuple[Any, ...] | None:
        return self.row


@dataclass
class FakeConn:
    """Holds one incident's status (None: no incident), on `CELL` with ranked `candidates`, and
    records the writes, as (statement verb, params); a failed transaction drops its writes, as
    Postgres does. `moved_meanwhile`: another operator changed the status after it was read."""

    status: str | None
    moved_meanwhile: bool = False
    candidates: list[dict[str, Any]] = field(default_factory=list)
    written: list[tuple[str, tuple[Any, ...]]] = field(default_factory=list)

    @contextmanager
    def transaction(self) -> Iterator[None]:
        before = list(self.written)
        try:
            yield
        except BaseException:
            self.written = before
            raise

    def execute(self, query: Any, params: tuple[Any, ...]) -> Result:
        if not isinstance(query, str):  # composed with psycopg.sql (no connection needed)
            query = query.as_string()
        if query.startswith("SELECT"):
            row = None if self.status is None else (self.status, [CELL], self.candidates)
            return Result(row)
        verb = query.split()[0]
        if verb not in {"INSERT", "UPDATE", "DELETE"}:
            raise AssertionError(f"unexpected statement in the fake: {verb}")
        self.written.append((verb, params))
        if verb == "UPDATE":
            if self.moved_meanwhile:
                return Result(rowcount=0)
            self.status = params[0]
        return Result()

    def audit(self) -> list[tuple[Any, ...]]:
        """The audit rows inserted (their params)."""
        return [p for verb, p in self.written if verb == "INSERT"]


@pytest.fixture(autouse=True)
def one_chain(monkeypatch: pytest.MonkeyPatch) -> None:
    """Every incident's own topology is the `NODE` chain, core first (the real query:
    `tests/integration/test_human_gate_schema.py`)."""
    monkeypatch.setattr(actions, "own_topology", lambda _conn, _cells: list(NODE.values()))
