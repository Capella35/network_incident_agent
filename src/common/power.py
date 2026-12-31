"""Power events: operational data the system may see (a site's alarm log), NOT ground truth
(milestone 11, step 2). SYNTHETIC: the fault injector writes them, the replay logs them to
Postgres `power_events`. Two kinds:
- a **dying gasp** is the last message a site sends over its still-working uplink as its power
  fails; a site whose uplinks are cut stays powered and can send nothing;
- an **on-battery** alarm (milestone 15) is sent when a site with a battery loses its mains, before
  it goes down (or not: the mains may return in time).
Some are lost, and some are false (for a gasp: a mains flicker the battery rides through), so
neither alone is ever a label. Kept here so every component shares the one type."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from enum import StrEnum


class PowerKind(StrEnum):
    DYING_GASP = "dying_gasp"
    ON_BATTERY = "on_battery"


@dataclass(frozen=True)
class PowerEvent:
    """A power message from one site (SYNTHETIC). Not ground truth: some are false."""

    event_id: str
    site_id: str
    sent_at: datetime
    kind: PowerKind = PowerKind.DYING_GASP
