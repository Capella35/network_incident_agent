"""The agent eval's existence check on the running Postgres, as `readonly`: every kind of ID an
answer may cite counts as existing, a transport link (milestone 10) and a power event (milestone
11) included, and an ID that is not there does not (2026-12-29: before links and power events
were looked up, 7 of 20 mesh answers citing real ones were counted as hallucinated)."""

from __future__ import annotations

import pytest

from common.db import Role, dict_rows
from evaluation import agent_eval as ev
from tests.integration.conftest import settings_for

pytestmark = pytest.mark.integration

_A_LINK = "SELECT link_id FROM topology_links ORDER BY link_id LIMIT 1"
_A_GASP = (
    "SELECT replay_run_id, event_id FROM power_events ORDER BY replay_run_id, event_id LIMIT 1"
)
_NOWHERE = "LNK-999999"


def test_links_and_power_events_exist_and_a_made_up_id_does_not() -> None:
    with settings_for(Role.READONLY).connect() as conn:
        links, gasps = dict_rows(conn, _A_LINK), dict_rows(conn, _A_GASP)
        if not links or not gasps:
            pytest.skip("no topology links or power events stored: make db-topology, a replay")
        link, (run, gasp) = links[0]["link_id"], gasps[0].values()
        ids = sorted({link, gasp, _NOWHERE})
        found = {row[0] for row in conn.execute(ev._EXISTING, {"ids": ids, "run": run}).fetchall()}
    assert found == {link, gasp}
