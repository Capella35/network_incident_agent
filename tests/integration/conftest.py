"""Shared fixtures for tests against the running stack (`make up`)."""

from __future__ import annotations

import uuid
from collections.abc import Iterator
from typing import Any, Protocol

import psycopg
import pytest
from psycopg.types.json import Jsonb

from common import kafka
from common.db import DbConfigError, DbSettings, Role
from common.domain import load_domain
from producer import replay

ck = pytest.importorskip("confluent_kafka")
ck_admin = pytest.importorskip("confluent_kafka.admin")

BOOTSTRAP = kafka.bootstrap_servers()


def unique(prefix: str) -> str:
    """A name no other test run uses (topics, consumer groups, replay run IDs)."""
    return f"{prefix}-{uuid.uuid4().hex[:8]}"


class MakeTopics(Protocol):
    def __call__(self, *specs: tuple[str, int]) -> list[str]: ...


@pytest.fixture
def make_topics() -> Iterator[MakeTopics]:
    """Factory: `make_topics(("raw", 6), ("dlq", 1))` creates throwaway topics (deleted after
    the test) and returns their names in the same order."""
    admin = ck_admin.AdminClient(kafka.base_config(BOOTSTRAP))
    try:
        admin.list_topics(timeout=5)
    except ck.KafkaException:
        pytest.skip("Kafka not reachable; run `make up` first")
    created: list[str] = []

    def make(*specs: tuple[str, int]) -> list[str]:
        names = [unique(f"it.{label}") for label, _ in specs]
        new = [ck_admin.NewTopic(n, p, 1) for n, (_, p) in zip(names, specs, strict=True)]
        for f in admin.create_topics(new).values():
            f.result(timeout=15)
        created.extend(names)
        return names

    yield make
    if created:  # the admin client rejects an empty delete list
        for f in admin.delete_topics(created).values():
            f.result(timeout=15)


@pytest.fixture
def producer() -> Any:
    """The replay's idempotent producer, pointed at the local broker."""
    return ck.Producer(replay.kafka_config(BOOTSTRAP))


def consume(topic: str, expected: int, max_wait_s: int = 60) -> list[tuple[int, str, bytes]]:
    """(partition, key, value) of up to `expected` messages from the start of `topic`, in a
    throwaway consumer group that never commits."""
    consumer = ck.Consumer(
        kafka.consumer_config(BOOTSTRAP, unique("it"), **{"auto.offset.reset": "earliest"})
    )
    consumer.subscribe([topic])
    got: list[tuple[int, str, bytes]] = []
    try:
        for _ in range(max_wait_s):
            # Ask only for what is missing: a batch consume blocks until it has that many.
            for m in consumer.consume(num_messages=max(1, expected - len(got)), timeout=1.0):
                assert m.error() is None, m.error()
                got.append((m.partition(), (m.key() or b"").decode(), m.value() or b""))
            if len(got) >= expected:
                break
    finally:
        consumer.close()
    return got


# What Postgres raises for a write a role may not make (readonly also runs read-only transactions).
REFUSED = (psycopg.errors.InsufficientPrivilege, psycopg.errors.ReadOnlySqlTransaction)


def settings_for(role: Role) -> DbSettings:
    """The stack's connection settings for `role`; skips the test without credentials."""
    try:
        return DbSettings.from_env(role)
    except DbConfigError as exc:
        pytest.skip(f"stack credentials not in the environment: {exc}")


@pytest.fixture
def writer_conn() -> Iterator[psycopg.Connection[Any]]:
    """A `pipeline_writer` connection; tests wrap writes in a transaction they roll back."""
    with settings_for(Role.PIPELINE_WRITER).connect() as conn:
        yield conn


_INSERT_INCIDENT = (
    "INSERT INTO incidents (incident_id, replay_run_id, opened_at, updated_at, settled,"
    " affected_cells, root_node_id, root_node_level, root_candidates, detector_model_version,"
    " correlator_version) VALUES (%s, %s, '2013-12-03 10:00+00', '2013-12-03 10:20+00', false,"
    " %s, %s, %s, %s, 'detector/1', %s)"
)


def incident_id() -> str:
    return load_domain().entity("Incident").make_id(uuid=uuid.uuid4())


def ranked(*nodes: str) -> list[dict[str, Any]]:
    """Root candidates in `nodes` order, as the correlator stores them."""
    return [{"node_id": n, "score": 1.0, "signature": None, "matches": {}} for n in nodes]


def insert_incident(
    conn: psycopg.Connection[Any], *, root: str, candidates: list[dict[str, Any]], version: str
) -> str:
    """Insert a test incident of a fresh run as the pipeline does (the caller rolls it back)."""
    new_id = incident_id()
    level = load_domain().topology_types()[0].name
    conn.execute(
        _INSERT_INCIDENT,
        (new_id, unique("run"), ["c1", "c2"], root, level, Jsonb(candidates), version),
    )
    return new_id
