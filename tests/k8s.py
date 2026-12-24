"""The Kubernetes app manifests (`infra/k8s/app/`, Milestone 7) read as YAML, for the manifest
tests and the integration test of KEDA's query."""

from __future__ import annotations

from pathlib import Path
from typing import Any

import yaml

K8S = Path(__file__).resolve().parents[1] / "infra" / "k8s"


def docs() -> list[dict[str, Any]]:
    """Every document of every app manifest."""
    return [
        doc
        for path in sorted((K8S / "app").glob("*.yaml"))
        for doc in yaml.safe_load_all(path.read_text())
        if doc
    ]


def one(kind: str, name: str) -> dict[str, Any]:
    """The only `kind` document named `name`."""
    [doc] = [d for d in docs() if d["kind"] == kind and d["metadata"]["name"] == name]
    return doc
