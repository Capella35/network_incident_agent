"""Power events: operational data the system may see (a site's alarm log), NOT ground truth
(milestone 11, step 2). SYNTHETIC: the fault injector writes them, the replay logs them to
Postgres `power_events`. A **dying gasp** is the last message a site sends over its still-working
uplink as its power fails; a site whose uplinks are cut stays powered and can send nothing.
Some are lost, and some are false (a mains flicker the battery rides through), so a gasp alone
is never a label. Kept here so every component shares the one type."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime


@dataclass(frozen=True)
class PowerEvent:
    """A dying gasp from one site (SYNTHETIC). Not ground truth: some are false."""

    event_id: str
    site_id: str
    sent_at: datetime
