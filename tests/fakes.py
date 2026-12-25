"""Test doubles shared by unit tests: a fake Kafka message and producer, a manual clock, fake
database settings, a fake topology reader."""

from __future__ import annotations

from collections.abc import Callable
from contextlib import nullcontext
from dataclasses import astuple, dataclass, field
from typing import Any

from common import telemetry
from producer.topology import LINK_COLUMNS, Index


@dataclass
class FakeKafkaMessage:
    """Stands in for `confluent_kafka.Message` (the read-only accessors the code uses)."""

    value_: bytes | None = None
    key_: bytes | None = None
    topic_: str = telemetry.TOPIC_RAW
    partition_: int = 0
    offset_: int = 0
    error_: Any = None

    def error(self) -> Any:
        return self.error_

    def value(self) -> bytes | None:
        return self.value_

    def key(self) -> bytes | None:
        return self.key_

    def topic(self) -> str:
        return self.topic_

    def partition(self) -> int:
        return self.partition_

    def offset(self) -> int:
        return self.offset_


@dataclass
class FakeProducer:
    """Stands in for `confluent_kafka.Producer` (`common.kafka.Producer`): keeps what was sent;
    each flush appends `<name>-flush` to `log` (to check ordering against other fakes), reports
    `unacked` messages as still queued, and calls each delivery callback with `error` (None:
    delivered)."""

    log: list[str]
    name: str
    unacked: int = 0
    error: Any = None
    sent: list[tuple[str, bytes, bytes]] = field(default_factory=list)
    callbacks: list[Callable[[Any, Any], None]] = field(default_factory=list)

    def produce(
        self,
        topic: str,
        *,
        value: bytes,
        key: bytes,
        on_delivery: Callable[[Any, Any], None] | None = None,
    ) -> None:
        self.sent.append((topic, key, value))
        if on_delivery is not None:
            self.callbacks.append(on_delivery)

    def flush(self, timeout: float) -> int:
        self.log.append(f"{self.name}-flush")
        for callback in self.callbacks:
            callback(self.error, None)
        self.callbacks.clear()
        return self.unacked


class FakeClock:
    """A manual monotonic clock: each read advances it by `tick`; `sleep` advances it too."""

    def __init__(self, start: float = 100.0, tick: float = 0.0) -> None:
        self.now = start
        self.tick = tick
        self.sleeps: list[float] = []

    def __call__(self) -> float:
        self.now += self.tick
        return self.now

    def sleep(self, seconds: float) -> None:
        self.sleeps.append(seconds)
        self.now += seconds


@dataclass
class FakeConsumer:
    """Stands in for `confluent_kafka.Consumer`: hands out `batches` in order (then nothing) and
    records `commit` and `close` in `events` (tests may append their own events to it)."""

    batches: list[list[FakeKafkaMessage]]
    events: list[str] = field(default_factory=list)

    def consume(self, num_messages: int, timeout: float) -> list[FakeKafkaMessage]:
        return self.batches.pop(0) if self.batches else []

    def commit(self, *, asynchronous: bool) -> None:
        self.events.append("commit")

    def close(self) -> None:
        self.events.append("close")


@dataclass
class FakeDbSettings:
    """Stands in for `common.db.DbSettings`: `connect()` yields `conn` (patch `from_env`)."""

    conn: Any = None

    def connect(self) -> Any:
        return nullcontext(self.conn)


class TopologyReader:
    """Answers `SELECT <columns> FROM <table>` from in-memory rows, by table name (the queries of
    `producer.topology.index_from_db`)."""

    def __init__(self, tables: dict[str, list[tuple[object, ...]]]) -> None:
        self.tables, self.rows = tables, list[tuple[object, ...]]()

    def execute(self, query: Any) -> TopologyReader:
        self.rows = self.tables[query.as_string(None).rsplit('"', 2)[-2]]
        return self

    def fetchall(self) -> list[tuple[object, ...]]:
        return self.rows


def topology_rows(index: Index, *, links: bool = True) -> dict[str, list[tuple[object, ...]]]:
    """`index`'s Postgres `topology_nodes` and `topology_links` rows (`links=False`: none)."""
    return {
        "topology_nodes": [astuple(n) for n in index.nodes.values()],
        "topology_links": [tuple(getattr(k, c) for c in LINK_COLUMNS) for k in index.links.values()]
        if links
        else [],
    }
