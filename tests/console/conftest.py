"""Shared console test doubles: a `console_writer` connection holding one incident."""

from __future__ import annotations

from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import dataclass, field
from typing import Any

from common.domain import load_domain

DOMAIN = load_domain()
# One valid node ID per topology level (`entities.yaml` ID formats).
NODE = {
    e.name: e.make_id(**({"site": 1, "sector": 1} if "{site}" in e.id_template else {"n": 1}))
    for e in DOMAIN.topology_types()
}


@dataclass
class Result:
    row: tuple[Any, ...] | None = None
    rowcount: int = 1

    def fetchone(self) -> tuple[Any, ...] | None:
        return self.row


@dataclass
class FakeConn:
    """Holds one incident's status (None: no incident) and records the writes, as
    (statement verb, params); a failed transaction drops its writes, as Postgres does.
    `moved_meanwhile`: another operator changed the status after it was read."""

    status: str | None
    moved_meanwhile: bool = False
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
            return Result(None if self.status is None else (self.status,))
        verb = query.split()[0]
        self.written.append((verb, params))
        if verb == "UPDATE":
            if self.moved_meanwhile:
                return Result(rowcount=0)
            self.status = params[0]
        return Result()

    def audit(self) -> list[tuple[Any, ...]]:
        """The audit rows inserted (their params)."""
        return [p for verb, p in self.written if verb == "INSERT"]
