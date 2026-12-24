"""Phoenix in Compose (milestone 10, step 7a), read as YAML, no Docker: 127.0.0.1 only (S1,
Rule 12), pinned tag (S5), memory-capped (R1), auth on, no outbound calls (Rule 2), secrets
only from the env file (Rule 8) and checked by the preflight (S2); the agent worker never waits
for it. The preflight script itself runs under `sh` on hand-written values."""

from __future__ import annotations

import os
import shutil
import subprocess
from pathlib import Path
from typing import Any

import pytest
import yaml

INFRA = Path(__file__).parent.parent / "infra"
SERVICES: dict[str, Any] = yaml.safe_load((INFRA / "docker-compose.yml").read_text())["services"]
PHOENIX = SERVICES["phoenix"]
SH = shutil.which("sh") or "/bin/sh"


def test_phoenix_listens_on_127_0_0_1_with_a_pinned_tag_and_a_memory_cap() -> None:
    assert [p.split(":")[0] for p in PHOENIX["ports"]] == ["127.0.0.1"]
    name, tag = PHOENIX["image"].rsplit(":", 1)
    assert name == "arizephoenix/phoenix" and tag.startswith("version-") and tag != "latest"
    assert PHOENIX["deploy"]["resources"]["limits"]["memory"]
    assert PHOENIX["profiles"] == ["console"]


def test_phoenix_has_auth_on_and_makes_no_outbound_calls() -> None:
    env = PHOENIX["environment"]
    assert env["PHOENIX_ENABLE_AUTH"] == "true"
    assert env["PHOENIX_ENABLE_STRONG_PASSWORD_POLICY"] == "true"  # noqa: S105 - a flag
    assert env["PHOENIX_TELEMETRY_ENABLED"] == "false"
    assert env["PHOENIX_ALLOW_EXTERNAL_RESOURCES"] == "false"
    assert env["PHOENIX_DISABLE_MODEL_COST_AUTO_UPDATE"] == "true"
    # its secrets come from the env file, never a value in the repo
    from_env = {k: v for k, v in env.items() if "SECRET" in k or "PASSWORD" in k}
    assert from_env == {
        "PHOENIX_SECRET": "${PHOENIX_SECRET:-}",
        "PHOENIX_DEFAULT_ADMIN_INITIAL_PASSWORD": "${PHOENIX_ADMIN_PASSWORD:-}",
        "PHOENIX_ENABLE_STRONG_PASSWORD_POLICY": "true",
    }


def test_phoenix_waits_for_its_preflight_and_the_worker_never_waits_for_phoenix() -> None:
    assert PHOENIX["depends_on"]["phoenix-preflight"]["condition"] == (
        "service_completed_successfully"
    )
    check = SERVICES["phoenix-preflight"]
    assert check["entrypoint"][-2:] == ["PHOENIX_SECRET", "PHOENIX_ADMIN_PASSWORD"]
    assert check["environment"]["MIN_LENGTH"] == "32"
    worker = SERVICES["agent-worker"]
    assert "phoenix" not in worker.get("depends_on", {})  # tracing is best effort
    assert worker["environment"]["PHOENIX_API_KEY"] == "${PHOENIX_API_KEY:-}"


def _preflight(
    tmp_path: Path, env: dict[str, str], *names: str
) -> subprocess.CompletedProcess[str]:
    example = tmp_path / "example"
    example.write_text("A_SECRET=change-me\nB_SECRET=change-me\n")
    return subprocess.run(  # noqa: S603 - fixed script, hand-written names, no shell
        [SH, str(INFRA / "preflight.sh"), *names],
        env={"PATH": os.environ["PATH"], "EXAMPLE": str(example), **env},
        capture_output=True,
        text=True,
        check=False,
    )


@pytest.mark.parametrize(
    ("env", "refused"),
    [
        ({"A_SECRET": "x" * 32, "B_SECRET": "y" * 32}, None),
        ({"A_SECRET": "x" * 32}, "B_SECRET is empty"),
        ({"A_SECRET": "change-me", "B_SECRET": "y" * 32}, "A_SECRET still has the"),
        ({"A_SECRET": "x" * 31, "B_SECRET": "y" * 32}, "A_SECRET is shorter than 32"),
    ],
)
def test_the_preflight_checks_the_names_it_is_given(
    tmp_path: Path, env: dict[str, str], refused: str | None
) -> None:
    done = _preflight(tmp_path, {"MIN_LENGTH": "32", **env}, "A_SECRET", "B_SECRET")
    assert (done.returncode == 0) == (refused is None)
    if refused:
        assert refused in done.stderr
    for value in env.values():
        assert value not in done.stdout + done.stderr  # names only, never values
