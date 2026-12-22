"""The agent worker (system-design step 3; DECISIONS 2026-12-22): runs the queued requests.

    python -m agent.worker        # the `agent-worker` service; `make console` starts it

One request at a time, so the per-run limiter (C5) and caps (C3) are also the whole agent's,
and the process's circuit breaker (`service.breaker`) sees every run. While the agent is off or
the breaker is open it takes nothing: requests wait queued. Each run goes through `service.ask`
(the same tools, prompt, caps, answer check and storage as before), its request marked running,
then done with the run (a failed run included: the run says why) or failed when no run could be
made. At start, a request a stopped worker left running is failed, never run twice. A separate
thread writes a heartbeat every `heartbeat_seconds`, also during a long run, with the breaker's
pause, so the console can tell an idle worker from a stopped or paused one.
"""

from __future__ import annotations

import logging
import sys
import threading
from collections.abc import Callable
from datetime import UTC, datetime, timedelta
from typing import Any

import psycopg

from agent import queue, service
from agent.config import AgentDisabled, load_config
from common import process
from common.db import DbConfigError, DbSettings, Role

log = logging.getLogger("agent.worker")


def serve_one(conn: Any, writer: Any) -> bool:
    """Run the next queued request if the agent may run now; whether one was taken. `conn` is
    `readonly`, `writer` is `agent_writer`."""
    reason = service.disabled_reason()
    if reason is not None:
        return False
    request = queue.next_request(conn)
    if request is None:
        return False
    queue.record(writer, request.request_id, queue.RUNNING)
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


def beat_until(writer_settings: DbSettings, stopped: threading.Event, every_s: float) -> None:
    """Write a heartbeat now and every `every_s` until `stopped` (its own connection)."""
    with writer_settings.connect() as writer:
        writer.autocommit = True
        while True:
            queue.heartbeat(writer, paused_until())
            if stopped.wait(every_s):
                return


def serve(conn: Any, writer: Any, stop: Callable[[], bool], wait: Callable[[float], Any]) -> int:
    """Run requests until `stop()`; `wait(s)` pauses when there is nothing to run. How many
    requests were taken."""
    poll = load_config().worker.poll_seconds
    taken = 0
    while not stop():
        if serve_one(conn, writer):
            taken += 1
        else:
            wait(poll)
    return taken


def main(argv: list[str] | None = None) -> int:
    del argv  # no options: settings are agent.yaml and the env file
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(name)s %(message)s")
    try:
        reader_settings = DbSettings.from_env(Role.READONLY)
        writer_settings = DbSettings.from_env(Role.AGENT_WRITER)
    except DbConfigError as exc:
        log.error("%s", exc)
        return 1
    stop = process.stop_on_signals(log)
    stopped = threading.Event()
    beats = threading.Thread(
        target=beat_until,
        args=(writer_settings, stopped, load_config().worker.heartbeat_seconds),
        daemon=True,
    )
    with reader_settings.connect() as conn, writer_settings.connect() as writer:
        conn.autocommit = writer.autocommit = True  # every read sees the latest requests
        log.info("failed %d requests left running", queue.fail_stranded(conn, writer))
        beats.start()
        taken = serve(conn, writer, stop, stopped.wait)
    stopped.set()
    beats.join()
    log.info("stopped after %d requests", taken)
    return 0


if __name__ == "__main__":
    sys.exit(main())
