"""Change-log entries: operational data the system may see (a NOC's change log), NOT ground
truth (milestone 2, step 1). SYNTHETIC: the fault injector writes them (most are harmless
decoys), the replay logs them to Postgres `change_events`, and the correlator reads them
(milestone 3). Kept here so every component shares the one type."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime


@dataclass(frozen=True)
class ChangeEvent:
    """A change applied to one site (SYNTHETIC). Not ground truth: most are decoys."""

    change_id: str
    site_id: str
    applied_at: datetime
