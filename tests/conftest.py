"""Fixtures shared across test packages."""

from __future__ import annotations

from collections.abc import Iterator
from pathlib import Path

import mlflow
import pytest

from agent import service


@pytest.fixture
def local_mlflow(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Iterator[None]:
    """A throwaway MLflow file store (mlflow-skinny has no SQL store; the file store is opt-in)."""
    monkeypatch.delenv("MLFLOW_TRACKING_URI", raising=False)  # MLflow sets it too: restored after
    monkeypatch.setenv("MLFLOW_ALLOW_FILE_STORE", "true")
    monkeypatch.setenv("MLFLOW_DISABLE_AGENT_HINT", "1")
    mlflow.set_tracking_uri((tmp_path / "mlruns").as_uri())
    yield
    mlflow.set_tracking_uri(None)  # type: ignore[arg-type]  # process-wide: later tests start clean


@pytest.fixture(autouse=True)
def fresh_breaker() -> Iterator[None]:
    """Each test starts with the agent's process-wide circuit breaker closed."""
    service.breaker.cache_clear()
    yield
    service.breaker.cache_clear()
