from __future__ import annotations

from datetime import UTC, datetime

from common.reports import ATTACH_MARGIN, FieldReport, reports_for
from common.telemetry import INTERVAL

OPENED = datetime(2013, 12, 3, 10, 0, tzinfo=UTC)
LAST = OPENED + 2 * INTERVAL  # the incident's last alarm


def _report(rid: str, site: str, at: datetime) -> FieldReport:
    return FieldReport(rid, site, at, f"text of {rid}")


def test_an_incident_gets_its_sites_reports_around_its_window_in_time_order() -> None:
    before = _report("RPT-1", "SITE-1", OPENED - ATTACH_MARGIN)  # a late detection's report
    during = _report("RPT-2", "SITE-2", OPENED + INTERVAL)
    after = _report("RPT-3", "SITE-1", LAST + ATTACH_MARGIN)
    too_early = _report("RPT-4", "SITE-1", OPENED - ATTACH_MARGIN - INTERVAL)
    too_late = _report("RPT-5", "SITE-1", LAST + ATTACH_MARGIN + INTERVAL)
    elsewhere = _report("RPT-6", "SITE-9", OPENED)
    every = [too_late, after, elsewhere, during, too_early, before]
    got = reports_for(every, {"SITE-1", "SITE-2"}, OPENED, LAST)
    assert got == [before, during, after]  # by place and time only; both ends inclusive


def test_ties_in_time_go_by_report_id() -> None:
    a, b = _report("RPT-2", "SITE-1", OPENED), _report("RPT-1", "SITE-1", OPENED)
    assert reports_for([a, b], {"SITE-1"}, OPENED, LAST) == [b, a]
    assert reports_for([a, b], set(), OPENED, LAST) == []
