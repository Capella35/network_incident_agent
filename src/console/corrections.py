"""Human corrections as labeled data for a reviewed retrain (milestone 4, step 7;
specs/05-classification.md, specs/07-human-gate.md).

    python -m console.corrections [--out data/corrections/corrections.parquet]
    make corrections

Reads, as the `readonly` role, every incident an operator corrected (`human_correction`, written
by `console.actions.act`) and writes one Parquet row per incident: its key and what it was
stored under (replay run, correlator, detector and classifier versions: enough to rebuild the
incident and its feature row on the offline parity path), the classifier's category, the
operator's correction (category, severity, team, root node and level, note) and who corrected it
when (the latest correcting `incident_audit` row). The file is read back and every row must give
back the stored correction exactly, or nothing is reported. Nothing is retrained: a person
reviews the file before any retrain (never automatic).

The incidents sit on a SYNTHETIC topology; on fault-injected replays their faults and field
reports are SYNTHETIC.
"""

from __future__ import annotations

import argparse
import sys
from collections.abc import Sequence
from pathlib import Path
from typing import Any

import polars as pl
import psycopg

from classification import columns
from common.db import DbConfigError, DbSettings, Role, dict_rows
from common.domain import load_domain

DEFAULT_OUT = Path("data/corrections/corrections.parquet")
PREDICTED = "predicted_fault_category"
# The `human_correction` JSON's keys (`console.actions.Correction.stored`); absent = null.
CORRECTION = (
    columns.CATEGORY, columns.SEVERITY, columns.TEAM, "root_node_id", "root_node_level", "note",
)  # fmt: skip
SCHEMA: dict[str, Any] = {
    columns.KEY: pl.String,
    "replay_run_id": pl.String,
    "correlator_version": pl.String,
    "detector_model_version": pl.String,
    "classifier_model_version": pl.String,
    "status": pl.String,
    PREDICTED: pl.String,
    **dict.fromkeys(CORRECTION, pl.String),
    "corrected_by": pl.String,
    "corrected_at": pl.Datetime("us", "UTC"),
}

_QUERY = """
SELECT i.incident_id, i.replay_run_id, i.correlator_version, i.detector_model_version,
       i.classifier_model_version, i.status, i.fault_category AS predicted_fault_category,
       i.human_correction, a.actor AS corrected_by, a.at AS corrected_at
FROM incidents i
LEFT JOIN LATERAL (
    SELECT actor, at FROM incident_audit
    WHERE incident_id = i.incident_id AND action = ANY(%s)
    ORDER BY event_id DESC LIMIT 1
) a ON true
WHERE i.human_correction IS NOT NULL
ORDER BY a.at NULLS FIRST, i.incident_id
"""


class RoundTripError(ValueError):
    """The written file does not give back the stored corrections."""


def fetch(conn: Any) -> list[dict[str, Any]]:
    """The corrected incidents, oldest correction first (`human_correction` as a dict). One
    without a correcting audit row (an action renamed in `lifecycle.yaml`, say) is still
    exported, first, with no `corrected_by` / `corrected_at`."""
    return dict_rows(conn, _QUERY, (load_domain().lifecycle.correcting(),))


def frame(rows: Sequence[dict[str, Any]]) -> pl.DataFrame:
    """`fetch` rows as the export's columns (`SCHEMA`), the correction spread over its own."""
    flat = [
        {
            **{k: r[k] for k in SCHEMA if k not in CORRECTION},
            **{k: r["human_correction"].get(k) for k in CORRECTION},
        }
        for r in rows
    ]
    return pl.DataFrame(flat, schema=SCHEMA)


def correction_of(row: dict[str, Any]) -> dict[str, Any]:
    """An export row's correction, as `human_correction` stores it."""
    return {k: row[k] for k in CORRECTION if row[k] is not None}


def export(rows: Sequence[dict[str, Any]], out: Path) -> pl.DataFrame:
    """Writes `rows` (from `fetch`) to `out` and returns the file read back. Raises
    RoundTripError, leaving `out` as it was, if a row would not give back its stored correction
    (a key the export does not know, say) or the file would not read back as written."""
    written = frame(rows)
    for row, stored in zip(written.iter_rows(named=True), rows, strict=True):
        if correction_of(row) != stored["human_correction"]:
            raise RoundTripError(f"{row[columns.KEY]}: the export loses part of its correction")
    out.parent.mkdir(parents=True, exist_ok=True)
    # Checked under a temporary name: a rejected export never replaces the last good one.
    tmp = out.with_name(f".{out.name}.tmp")
    try:
        written.write_parquet(tmp)
        back = pl.read_parquet(tmp)
        if not back.equals(written):
            raise RoundTripError(f"{out} would not read back as written")
        tmp.replace(out)
    finally:
        tmp.unlink(missing_ok=True)
    return back


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--out", type=Path, default=DEFAULT_OUT)
    args = parser.parse_args(argv)
    try:
        with DbSettings.from_env(Role.READONLY).connect() as conn:
            rows = fetch(conn)
        back = export(rows, args.out)
    except (DbConfigError, psycopg.Error, RoundTripError, OSError) as exc:
        print(f"corrections: {exc}", file=sys.stderr)
        return 1
    print(f"{back.height} corrected incidents -> {args.out} (round-trip checked)")
    print("For a reviewed retrain only: nothing is retrained from this file automatically.")
    if back.height:
        print(
            back.select(columns.KEY, PREDICTED, columns.CATEGORY, columns.SEVERITY, "corrected_by")
        )
    return 0


if __name__ == "__main__":
    sys.exit(main())
