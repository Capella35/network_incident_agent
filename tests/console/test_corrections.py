from __future__ import annotations

from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import polars as pl
import pytest

from classification import columns
from common.db import DbSettings
from console import corrections
from console.actions import Correction
from tests.console.conftest import DOMAIN, NODE

REAL = next(f for f in DOMAIN.faults.values() if f.is_real)
NONE = next(f for f in DOMAIN.faults.values() if not f.is_real)
CORRECTING = DOMAIN.lifecycle.correcting()


def _row(incident: str, correction: Correction) -> dict[str, Any]:
    """A `fetch` row holding what `console.actions.act` stores for `correction`."""
    return {
        columns.KEY: incident,
        "replay_run_id": "run-1",
        "correlator_version": "correlation/1",
        "detector_model_version": "detector/1",
        "classifier_model_version": "classifier/4",
        "status": DOMAIN.lifecycle.actions[CORRECTING[0]].to,
        corrections.PREDICTED: NONE.name,
        "human_correction": correction.stored(),
        "corrected_by": "anna",
        "corrected_at": datetime(2026, 12, 1, 8, 51, tzinfo=UTC),
    }


ROWS = [
    _row("INC-1", Correction(REAL.name, NODE[REAL.root_levels[0]], "seen on site")),
    _row("INC-2", Correction(NONE.name, None)),
]


class _Conn:
    """A readonly connection (its own cursor) holding `fetch`'s rows."""

    def __init__(self, rows: list[dict[str, Any]]) -> None:
        self.rows = rows
        self.params: tuple[Any, ...] = ()

    def __enter__(self) -> _Conn:
        return self

    def __exit__(self, *_exc: object) -> None:
        return None

    def cursor(self, row_factory: Any) -> _Conn:
        return self

    def execute(self, _query: str, params: tuple[Any, ...]) -> _Conn:
        self.params = params
        return self

    def fetchall(self) -> list[dict[str, Any]]:
        return self.rows


def test_a_correction_round_trips_through_the_export(tmp_path: Path) -> None:
    out = tmp_path / "corrections" / "c.parquet"
    back = corrections.export(ROWS, out)
    assert back.schema == pl.Schema(corrections.SCHEMA)
    real, none = back.iter_rows(named=True)
    # The exported labels give back the correction the console stored.
    stored = ROWS[0]["human_correction"]
    assert Correction(real[columns.CATEGORY], real["root_node_id"], real["note"]).stored() == stored
    assert real[corrections.PREDICTED] == NONE.name  # what the classifier said, kept beside it
    assert none["root_node_id"] is None
    assert corrections.correction_of(none) == {"fault_category": NONE.name, "note": ""}


def test_a_correction_the_export_would_lose_part_of_is_refused(tmp_path: Path) -> None:
    row = {**ROWS[0], "human_correction": {**ROWS[0]["human_correction"], "extra": "x"}}
    with pytest.raises(corrections.RoundTripError, match="INC-1"):
        corrections.export([row], tmp_path / "c.parquet")


def test_a_file_that_does_not_read_back_leaves_the_last_export(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    out = tmp_path / "c.parquet"
    corrections.export(ROWS, out)
    monkeypatch.setattr(pl, "read_parquet", lambda _p: pl.DataFrame())
    with pytest.raises(corrections.RoundTripError, match="read back"):
        corrections.export(ROWS[:1], out)
    monkeypatch.undo()
    assert pl.read_parquet(out).height == len(ROWS)
    assert [p.name for p in tmp_path.iterdir()] == [out.name]  # no temporary file left


def test_a_correction_without_its_audit_row_is_still_exported(tmp_path: Path) -> None:
    row = {**ROWS[0], "corrected_by": None, "corrected_at": None}
    assert corrections.export([row], tmp_path / "c.parquet")["corrected_by"].to_list() == [None]


def test_nothing_corrected_is_an_empty_file_with_the_columns(tmp_path: Path) -> None:
    assert corrections.export([], tmp_path / "c.parquet").columns == list(corrections.SCHEMA)


def test_fetch_asks_for_the_correcting_actions() -> None:
    conn = _Conn(ROWS)
    assert corrections.fetch(conn) == ROWS
    assert conn.params == (CORRECTING,)


def test_the_cli_exports_as_readonly(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    monkeypatch.setenv("READONLY_PASSWORD", "unused-by-the-fake")
    roles = []

    def connect(settings: DbSettings) -> _Conn:
        roles.append(settings.role)
        return _Conn(ROWS)

    monkeypatch.setattr(DbSettings, "connect", connect)
    out = tmp_path / "c.parquet"
    assert corrections.main(["--out", str(out)]) == 0
    assert roles == ["readonly"]
    assert pl.read_parquet(out).height == len(ROWS)
    assert "2 corrected incidents" in capsys.readouterr().out


def test_the_cli_reports_a_missing_password_in_one_line(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    monkeypatch.delenv("READONLY_PASSWORD", raising=False)
    assert corrections.main([]) == 1
    assert capsys.readouterr().err.startswith("corrections: READONLY_PASSWORD is not set")
