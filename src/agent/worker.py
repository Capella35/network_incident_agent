"""The agent worker (system-design step 3; DECISIONS 2026-12-22): runs the queued requests.

    python -m agent.worker        # the `agent-worker` service; `make console` starts it

One request at a time per worker; several workers can share the queue (Milestone 7), each
named by `worker_id` and taking a request only by `queue.claim`, which one worker wins. Each
worker's limiter gets its share of the account's rate (`AGENT_WORKERS`, C5), and its circuit
breaker (`service.breaker`) sees its own runs. While the agent is off or the breaker is open it
takes nothing: requests wait queued. Each run goes through `service.ask` (the same tools,
prompt, caps, answer check and storage as before), then is recorded done with the run (a failed
run included: the run says why) or failed when no run could be made. A request whose worker
stopped beating is failed, never run twice: at start and whenever the queue is idle. A separate
thread writes a heartbeat every `heartbeat_seconds`, also during a long run, with the breaker's
pause, so the console can tell idle workers from stopped or paused ones.
"""

from __future__ import annotations

import logging
import socket
import sys
import threading
import uuid
from collections.abc import Callable
from datetime import UTC, datetime, timedelta
from typing import Any

import psycopg

from agent import queue, service, tracing
from agent.config import AgentDisabled, load_config
from common import process
from common.db import DbConfigError, DbSettings, Role

log = logging.getLogger("agent.worker")


def new_worker_id() -> str:
    """This process's name in the queue: its host (a container or pod) and a random suffix."""
    return f"{socket.gethostname()}-{uuid.uuid4().hex[:8]}"


def serve_one(conn: Any, writer: Any, worker_id: str) -> bool:
    """Claim and run the first queued request another worker has not claimed, if the agent may
    run now; whether one was taken. `conn` is `readonly`, `writer` is `agent_writer`."""
    if service.disabled_reason() is not None:
        return False
    claims = (r for r in queue.queued(conn) if queue.claim(writer, r.request_id, worker_id))
    request = next(claims, None)  # stops at the first claim won
    if request is None:
        return False
    try:
        run = service.ask(conn, request.question, writer=writer)
    except (AgentDisabled, LookupError) as exc:
        queue.record(writer, request.request_id, queue.FAILED, reason=str(exc))
    except psycopg.Error as exc:  # the run could not be read or stored: no detail kept
        reason = f"the database refused the run ({type(exc).__name__})"
        queue.record(writer, request.request_id, queue.FAILED, reason=reason)
    else:
        queue.record(writer, request.request_id, queue.DONE, run_id=run.run_id)
    return True


def paused_until() -> datetime | None:
    """When the breaker closes again, or None if it is closed."""
    wait = service.breaker().paused_for()
    return datetime.now(UTC) + timedelta(seconds=wait) if wait > 0 else None


def beat_until(
    writer_settings: DbSettings, worker_id: str, stopped: threading.Event, every_s: float
) -> None:
    """Write `worker_id`'s heartbeat every `every_s` until `stopped` (its own connection; the
    first beat is written before the worker claims anything, by `main`)."""
    with writer_settings.connect() as writer:
        writer.autocommit = True
        while not stopped.wait(every_s):
            queue.heartbeat(writer, worker_id, paused_until())


def serve(
    conn: Any, writer: Any, worker_id: str, stop: Callable[[], bool], wait: Callable[[float], Any]
) -> int:
    """Run requests until `stop()`; when there is nothing to run, fail stranded requests and
    `wait(s)`. How many requests were taken."""
    cfg = load_config().worker
    taken = 0
    while not stop():
        if serve_one(conn, writer, worker_id):
            taken += 1
        else:
            queue.fail_stranded(conn, writer, cfg.stale_after)
            wait(cfg.poll_seconds)
    return taken


def main(argv: list[str] | None = None) -> int:
    del argv  # no options: settings are agent.yaml and the env file
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(name)s %(message)s")
    tracing.start()
    try:
        reader_settings = DbSettings.from_env(Role.READONLY)
        writer_settings = DbSettings.from_env(Role.AGENT_WRITER)
    except DbConfigError as exc:
        log.error("%s", exc)
        return 1
    stop = process.stop_on_signals(log)
    stopped, worker_id, cfg = threading.Event(), new_worker_id(), load_config().worker
    beats = threading.Thread(
        target=beat_until,
        args=(writer_settings, worker_id, stopped, cfg.heartbeat_seconds),
        daemon=True,
    )
    with reader_settings.connect() as conn, writer_settings.connect() as writer:
        conn.autocommit = writer.autocommit = True  # every read sees the latest requests
        stranded = queue.fail_stranded(conn, writer, cfg.stale_after)
        log.info("worker %s: failed %d requests left running", worker_id, stranded)
        queue.heartbeat(writer, worker_id, paused_until())  # alive before its first claim
        beats.start()
        # A worker whose heartbeat thread died looks stopped to its peers, which fail its runs:
        # it stops too (its container or pod is restarted).
        taken = serve(conn, writer, worker_id, lambda: stop() or not beats.is_alive(), stopped.wait)
    stopped.set()
    beats.join()
    if not stop():
        log.error("worker %s: the heartbeat stopped; stopping after %d requests", worker_id, taken)
        return 1
    log.info("stopped after %d requests", taken)
    return 0


if __name__ == "__main__":
    sys.exit(main())
