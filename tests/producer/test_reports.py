from __future__ import annotations

import itertools
from dataclasses import dataclass, replace
from datetime import UTC, datetime
from importlib.resources import files
from typing import Any

import pytest
from pydantic import ValidationError

from common import splits, telemetry
from common.domain import load_domain
from common.domain.loader import read_yaml, settings_of
from common.reports import ATTACH_MARGIN
from producer import reports, topology

VAL = splits.Split.VALIDATION
T0 = datetime.combine(splits.days(VAL)[0], datetime.min.time(), UTC)
CFG = reports.load_config()
REAL = sorted(n for n, f in load_domain().faults.items() if f.is_real)
N = 3000  # faults: enough for the shares to land within a few points


@dataclass(frozen=True)
class Fault:  # the `reports.Fault` protocol, without the injector
    fault_type: str
    cells: tuple[str, ...]
    onset: datetime

    @property
    def end(self) -> datetime:
        return self.onset + 3 * telemetry.INTERVAL

    @property
    def noticed_cells(self) -> tuple[str, ...]:
        return self.cells


def _faults(n: int = N) -> list[Fault]:
    """`n` faults, cycling over the real types, on SITE-1's or AGG-1's cells, one per hour."""
    site1 = ("CELL-1-1", "CELL-1-2", "CELL-1-3")
    agg1 = (*site1, "CELL-2-1", "CELL-2-2", "CELL-2-3")
    return [
        Fault(REAL[i % len(REAL)], agg1 if i % 2 else site1, T0 + 6 * i * telemetry.INTERVAL)
        for i in range(n)
    ]


def _kind(text: str, fam: reports.Family, ftype: str | None) -> str:
    """'vague', 'own' (the fault's symptoms), 'wrong' (another type's), from the report text."""
    if any(v in text for v in fam.vague):
        return "vague"
    owner = next(t for t, lines in fam.symptoms.items() if any(s in text for s in lines))
    return "own" if owner == ftype else "wrong"


def test_every_split_has_its_own_wording() -> None:
    lines = {split: fam.lines() for split, fam in CFG.families.items()}
    assert set(lines) == set(splits.Split)
    for a, b in itertools.combinations(lines, 2):
        assert lines[a].isdisjoint(lines[b]), (a, b)


def test_reports_follow_the_configured_shares(index: topology.Index) -> None:
    faults = _faults()
    no_decoys = CFG.model_copy(update={"decoys_per_day": (0, 0)})  # fault reports only
    fam, site_of = CFG.families[VAL], index.cell_sites()
    kinds = []
    for r in reports.generate(faults, index, no_decoys, VAL, seed=7):
        # faults are 6 intervals apart and a report comes 1-6 after the onset: its fault by position
        f = faults[(r.reported_at - T0 - telemetry.INTERVAL) // (6 * telemetry.INTERVAL)]
        assert r.site_id in {site_of[c] for c in f.cells}  # a site the fault touched
        kinds.append(_kind(r.text, fam, f.fault_type))
    assert abs(len(kinds) / N - CFG.report_share) < 0.03  # some faults get no report
    assert abs(kinds.count("vague") / len(kinds) - CFG.vague_share) < 0.03
    assert abs(kinds.count("wrong") / len(kinds) - CFG.wrong_share) < 0.03


def test_decoys_land_on_every_split_day_within_the_configured_count(
    index: topology.Index,
) -> None:
    made = reports.generate([], index, CFG, VAL, seed=7)  # no faults: decoys only
    low, high = CFG.decoys_per_day
    per_day = {d: 0 for d in splits.days(VAL)}
    for r in made:
        per_day[r.reported_at.astimezone(telemetry.LOCAL_TZ).date()] += 1
    assert all(low <= n <= high for n in per_day.values()), per_day
    assert {r.site_id for r in made} <= set(index.of_type(index.site_type))


def test_decoys_avoid_every_site_and_time_where_a_fault_could_be_seen(
    index: topology.Index,
) -> None:
    site_of = index.cell_sites()
    on_site1 = Fault(REAL[0], ("CELL-1-1",), T0)
    busy_days = [replace(on_site1, onset=T0 + k * 6 * telemetry.INTERVAL) for k in range(14 * 24)]
    decoys = reports.generate(
        busy_days, index, CFG.model_copy(update={"report_share": 0.0}), VAL, 7
    )
    assert decoys  # SITE-2 and SITE-3 stay free
    for r in decoys:
        assert not any(
            r.site_id in {site_of[c] for c in f.cells}
            and f.onset - ATTACH_MARGIN <= r.reported_at <= f.end + ATTACH_MARGIN
            for f in busy_days
        )


def test_ids_follow_time_so_they_never_tell_a_decoy_from_a_report(
    index: topology.Index,
) -> None:
    made = reports.generate(_faults(200), index, CFG, VAL, seed=7)
    numbers = [int(r.report_id.removeprefix("RPT-")) for r in made]
    assert numbers == list(range(1, len(made) + 1))  # time order = ID order


def test_text_uses_only_the_splits_wording_and_never_names_a_fault(
    index: topology.Index,
) -> None:
    others = set().union(*(f.lines() for s, f in CFG.families.items() if s is not VAL))
    for r in reports.generate(_faults(300), index, CFG, VAL, seed=7):
        assert r.site_id in r.text
        assert not any(line in r.text for line in others)
        assert not any(t in r.text or t.replace("_", " ") in r.text for t in REAL)


def test_reports_are_deterministic_with_valid_ids(index: topology.Index) -> None:
    a = reports.generate(_faults(200), index, CFG, VAL, seed=7)
    assert a == reports.generate(_faults(200), index, CFG, VAL, seed=7)
    assert a != reports.generate(_faults(200), index, CFG, VAL, seed=8)
    entity = load_domain().entity("FieldReport")
    assert all(entity.matches(r.report_id) for r in a)
    assert len({r.report_id for r in a}) == len(a)
    assert a == sorted(a, key=lambda r: (r.reported_at, r.report_id))


def _raw() -> dict[str, Any]:
    """The project's config as `load_config` reads it, without its `version`."""
    return settings_of(read_yaml(files("producer").joinpath("reports_config.yaml")))


@pytest.mark.parametrize(
    ("change", "match"),
    [
        (lambda r: r["families"].pop("test"), "no template family"),
        (
            lambda r: r["families"]["test"]["vague"].append(r["families"]["train"]["vague"][0]),
            "share wording",
        ),
        (lambda r: r["families"]["train"]["symptoms"].pop("backhaul"), "exactly the fault types"),
        (lambda r: r["families"]["train"]["openers"].append("No site here: {symptom}"), "{site}"),
        (lambda r: r.update(vague_share=0.9, wrong_share=0.2), "at most 1"),
        (lambda r: r.update(delay_intervals=[6, 1]), "low <= high"),
        (
            lambda r: r["families"]["train"]["vague"].append("the site lost power"),
            "may not name a fault type",
        ),
        (
            lambda r: r["families"]["train"]["symptoms"]["congestion"].append(
                r["families"]["train"]["vague"][0]
            ),
            "once per family",
        ),
    ],
)
def test_config_rejects_bad_files(change: object, match: str) -> None:
    raw = _raw()
    change(raw)  # type: ignore[operator]
    with pytest.raises(ValidationError, match=match):
        reports.Config(**raw)


def test_a_fault_nobody_notices_gets_no_report(index: topology.Index) -> None:
    @dataclass(frozen=True)
    class Unnoticed(Fault):
        @property
        def noticed_cells(self) -> tuple[str, ...]:
            return ()  # e.g. a link cut fully rerouted around

    always = CFG.model_copy(update={"report_share": 1.0, "decoys_per_day": (0, 0)})
    quiet = [Unnoticed(REAL[0], ("CELL-1-1",), T0)]
    assert reports.generate(quiet, index, always, VAL, seed=7) == []
    assert (
        len(reports.generate([Fault(REAL[0], ("CELL-1-1",), T0)], index, always, VAL, seed=7)) == 1
    )
