"""Field reports: SYNTHETIC human-style trouble tickets (milestone 4, step 2;
specs/05-classification.md, "Noisy reports"). Operational data the system may see, like a
NOC's ticket queue, NOT ground truth: the report generator (`producer.reports`) writes them
from the fault schedule, often vague, sometimes wrong, sometimes missing, plus decoys where
nothing is wrong; the replay logs them to Postgres `field_reports`. A report names a site and a
time, never a fault: an incident gets the reports on its sites around its window (`reports_for`).

Kept in `common` so the producer, the classifier and the console share the one type."""

from __future__ import annotations

from collections.abc import Collection, Iterable
from dataclasses import dataclass
from datetime import datetime, timedelta


@dataclass(frozen=True)
class FieldReport:
    """One report about one site (SYNTHETIC text; not ground truth)."""

    report_id: str
    site_id: str
    reported_at: datetime
    text: str


# A report usually comes after the onset, while a gradual fault may be detected well after it: an
# incident is linked to its sites' reports from this long before its first alarm to this long
# after its last (a NOC's rule of thumb for tickets around an incident; not the generator's delay).
ATTACH_MARGIN = timedelta(hours=1)


def reports_for(
    reports: Iterable[FieldReport],
    sites: Collection[str],
    opened_at: datetime,
    updated_at: datetime,
) -> list[FieldReport]:
    """The reports on `sites` within `ATTACH_MARGIN` of an incident opened at `opened_at` with its
    last alarm at `updated_at` (both inclusive), in time order (then by ID). By place and time
    only, never by fault."""
    start, end = opened_at - ATTACH_MARGIN, updated_at + ATTACH_MARGIN
    hits = (r for r in reports if r.site_id in sites and start <= r.reported_at <= end)
    return sorted(hits, key=lambda r: (r.reported_at, r.report_id))
