"""SYNTHETIC field reports from the fault schedule (milestone 4, step 2; what a report is:
`common.reports`).

For each injected fault, maybe a report at one of its sites a little after the onset: its
symptoms in the split's own wording, sometimes vague, sometimes another fault type's; plus decoys
at random sites and times (`reports_config.yaml`). Like the injector it lives in `producer` and
never reads the fault signatures (Rule 15). Deterministic in (split seed, config, topology,
schedule): the whole split's reports are made at once and a replay keeps those in its window, so
a day's reports do not depend on which days are replayed with it.
"""

from __future__ import annotations

import itertools
import random
import re
from collections.abc import Sequence
from datetime import datetime
from importlib.resources import files
from pathlib import Path
from typing import Any, Protocol

import psycopg
from psycopg import sql
from pydantic import Field, model_validator

from common import splits, telemetry
from common.db import insert_into
from common.domain import load_domain
from common.domain.loader import FrozenModel, read_config, require_ordered
from common.reports import ATTACH_MARGIN, FieldReport
from producer import milan, topology

Share = float  # in [0, 1]


class Fault(Protocol):
    """What a report is written from (`injector.InjectedFault`): what, where, when."""

    @property
    def fault_type(self) -> str: ...
    @property
    def cells(self) -> tuple[str, ...]: ...
    @property
    def noticed_cells(self) -> tuple[str, ...]: ...  # where a customer notices it; () = nowhere
    @property
    def onset(self) -> datetime: ...
    @property
    def end(self) -> datetime: ...


class Family(FrozenModel):
    """One split's wording: openers ("... {site} ... {symptom} ..."), vague lines, and
    symptom lines per real fault type."""

    openers: tuple[str, ...] = Field(min_length=1)
    vague: tuple[str, ...] = Field(min_length=1)
    symptoms: dict[str, tuple[str, ...]]

    @model_validator(mode="after")
    def _check(self) -> Family:
        if bad := [o for o in self.openers if "{site}" not in o or "{symptom}" not in o]:
            raise ValueError(f"openers need {{site}} and {{symptom}}: {bad}")
        if empty := [t for t, lines in self.symptoms.items() if not lines]:
            raise ValueError(f"no symptom lines for {empty}")
        every = [*self.openers, *self.vague, *itertools.chain(*self.symptoms.values())]
        if dupes := sorted({x for x in every if every.count(x) > 1}):
            raise ValueError(f"a line may appear once per family: {dupes}")
        real = (n for n, f in load_domain().faults.items() if f.is_real)
        names = re.compile(r"\b(" + "|".join(w for n in real for w in n.split("_")) + ")", re.I)
        said = (*self.vague, *itertools.chain(*self.symptoms.values()))
        if named := [x for x in said if names.search(x)]:
            raise ValueError(f"symptom and vague lines may not name a fault type: {named}")
        return self

    def lines(self) -> set[str]:
        return {*self.openers, *self.vague, *itertools.chain(*self.symptoms.values())}


class Config(FrozenModel):
    seed_offset: int
    report_share: Share = Field(ge=0, le=1)
    vague_share: Share = Field(ge=0, le=1)
    wrong_share: Share = Field(ge=0, le=1)
    delay_intervals: tuple[int, int]
    decoys_per_day: tuple[int, int]
    decoy_vague_share: Share = Field(ge=0, le=1)  # else a random fault type's symptoms
    families: dict[splits.Split, Family]

    @model_validator(mode="after")
    def _check(self) -> Config:
        if self.vague_share + self.wrong_share > 1:
            raise ValueError("vague_share + wrong_share must be at most 1")
        require_ordered(delay_intervals=self.delay_intervals, decoys_per_day=self.decoys_per_day)
        if missing := set(splits.Split) - set(self.families):
            raise ValueError(f"no template family for {sorted(missing)}")
        real = set(load_domain().real_faults())
        for split, fam in self.families.items():
            if set(fam.symptoms) != real:
                raise ValueError(f"{split}: symptoms must cover exactly the fault types {real}")
        for a, b in itertools.combinations(self.families, 2):
            if shared := self.families[a].lines() & self.families[b].lines():
                raise ValueError(f"{a} and {b} share wording (unseen templates): {shared}")
        return self


_MAX_TRIES = 200  # draws for a decoy's place and time before skipping it


def _fault_spans(
    faults: Sequence[Fault], site_of: dict[str, str]
) -> dict[str, list[tuple[datetime, datetime]]]:
    """Per site, when a fault there (or an incident's report window around it) could be seen."""
    spans: dict[str, list[tuple[datetime, datetime]]] = {}
    for f in faults:
        for site in {site_of[c] for c in f.cells}:
            spans.setdefault(site, []).append((f.onset - ATTACH_MARGIN, f.end + ATTACH_MARGIN))
    return spans


def load_config(path: Path | None = None) -> Config:
    return read_config(Config, path or files("producer").joinpath("reports_config.yaml"))


def generate(
    faults: Sequence[Fault],
    index: topology.Index,
    cfg: Config,
    split: splits.Split,
    seed: int,
) -> list[FieldReport]:
    """The split's reports for its whole `faults` schedule (`injector.schedule`), with `seed`
    the split's injector seed, sorted by time then ID."""
    rng = random.Random(seed + cfg.seed_offset)  # noqa: S311 - seeded simulation
    fam, site_of = cfg.families[split], index.cell_sites()
    types = sorted(fam.symptoms)
    drafts: list[tuple[str, datetime, str]] = []
    for f in faults:
        if not f.noticed_cells or rng.random() >= cfg.report_share:
            continue  # nobody notices a fault rerouted around
        site = rng.choice(sorted({site_of[c] for c in f.noticed_cells}))
        at = f.onset + rng.randint(*cfg.delay_intervals) * telemetry.INTERVAL
        roll = rng.random()
        if roll < cfg.vague_share:
            symptom = rng.choice(fam.vague)
        else:
            wrong = roll < cfg.vague_share + cfg.wrong_share
            ftype = rng.choice([t for t in types if t != f.fault_type]) if wrong else f.fault_type
            symptom = rng.choice(fam.symptoms[ftype])
        drafts.append((site, at, symptom))
    sites = index.of_type(index.site_type)
    busy = _fault_spans(faults, site_of)
    for day in splits.days(split):
        slots = milan.day_intervals(day)
        for _ in range(rng.randint(*cfg.decoys_per_day)):
            vague = rng.random() < cfg.decoy_vague_share
            lines = fam.vague if vague else fam.symptoms[rng.choice(types)]
            text = rng.choice(lines)
            for _try in range(_MAX_TRIES):  # where and when nothing is injected (or nearby)
                site, at = rng.choice(sites), rng.choice(slots)
                if not any(start <= at <= end for start, end in busy.get(site, ())):
                    drafts.append((site, at, text))
                    break
    # numbered in time order: a report's ID says nothing about whether it is a decoy
    drafts.sort(key=lambda d: (d[1], d[0], d[2]))
    report = load_domain().entity("FieldReport")
    made = [
        FieldReport(
            report.make_id(n=i), site, at, rng.choice(fam.openers).format(site=site, symptom=s)
        )
        for i, (site, at, s) in enumerate(drafts, start=1)
    ]
    return sorted(made, key=lambda r: (r.reported_at, r.report_id))


_COLUMNS = ("replay_run_id", "report_id", "site_id", "reported_at", "text")
_UPSERT = insert_into("field_reports", _COLUMNS) + sql.SQL(
    " ON CONFLICT (replay_run_id, report_id) DO UPDATE SET site_id = EXCLUDED.site_id,"
    " reported_at = EXCLUDED.reported_at, text = EXCLUDED.text"
)


def write_field_reports(
    conn: psycopg.Connection[Any], replay_run_id: str, made: Sequence[FieldReport]
) -> None:
    """Upsert a run's field reports (operational data, not ground truth)."""
    with conn.transaction(), conn.cursor() as cur:
        cur.executemany(
            _UPSERT, [(replay_run_id, r.report_id, r.site_id, r.reported_at, r.text) for r in made]
        )
