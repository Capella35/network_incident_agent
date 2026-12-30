"""`infra/db/018_drop_label_source.sql` against the running Postgres (milestone 11, step 8): on a
database that never ran the deleted 017 (no `label_source`: a fresh volume) it is a no-op, and on
one where 017 ran it drops the column. Each case runs as the database owner, as `make db-migrate`
does, inside one transaction that is rolled back: the stack's schema is left as it was."""

from __future__ import annotations

import shutil
import subprocess

import pytest

pytestmark = pytest.mark.integration

PROJECT = "netops"  # `name:` in infra/docker-compose.yml
MIGRATION = "/docker-entrypoint-initdb.d/018_drop_label_source.sql"  # infra/db, mounted read-only
_COLUMN = (
    "SELECT count(*) FROM information_schema.columns "
    "WHERE table_name = 'incidents' AND column_name = 'label_source';"
)
_AS_017 = "ALTER TABLE incidents ADD COLUMN label_source text;"  # what 017 did


def _as_owner(script: str) -> str:
    """`script` run by psql as the database owner in the postgres container; its output."""
    docker = shutil.which("docker")
    if docker is None:
        pytest.skip("docker CLI not found")
    out = subprocess.run(  # noqa: S603 - fixed argv, no shell on the host, script on stdin
        [
            docker,
            "exec",
            "-i",
            f"{PROJECT}-postgres-1",
            "sh",
            "-c",
            'psql -q -tA -v ON_ERROR_STOP=1 -U "$POSTGRES_USER" -d "$POSTGRES_DB"',
        ],
        input=script,
        capture_output=True,
        text=True,
        check=False,
    )
    if out.returncode != 0 and "No such container" in out.stderr:
        pytest.skip("postgres container not found; run `make up` first")
    assert out.returncode == 0, out.stderr
    return out.stdout


@pytest.mark.parametrize("ran_017", [False, True], ids=["fresh", "after-017"])
def test_018_leaves_no_label_source(ran_017: bool) -> None:
    before = _as_owner(_COLUMN)
    assert before.strip() == "0", "the stack's schema still has label_source: make db-migrate"
    lines = _as_owner(
        "\n".join(
            [
                "BEGIN;",
                *([_AS_017] if ran_017 else []),
                _COLUMN,
                f"\\i {MIGRATION}",
                _COLUMN,
                "ROLLBACK;",
            ]
        )
    ).split()
    assert lines == ["1" if ran_017 else "0", "0"]
