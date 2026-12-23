"""The Kubernetes files (Milestone 7, `infra/k8s/`), read as YAML, no cluster: every port and the
API on 127.0.0.1 only (S1), every image pinned (S5) and the app's the one Compose builds, every
container memory-capped (R1), no Secret or secret value in a file (Rule 8), no API token in a pod.
"""

from __future__ import annotations

import re
from pathlib import Path
from typing import Any

import pytest
import yaml

K8S = Path(__file__).resolve().parents[1] / "infra" / "k8s"
COMPOSE = K8S.parent / "docker-compose.yml"
PINNED = re.compile(r"^[\w./-]+:[\w.-]+$")  # name:tag, the tag not `latest`
SECRET_NAME = re.compile(r"PASSWORD|KEY|OPERATORS|TOKEN", re.IGNORECASE)


def _docs() -> list[dict[str, Any]]:
    return [
        doc
        for path in sorted((K8S / "app").glob("*.yaml"))
        for doc in yaml.safe_load_all(path.read_text())
        if doc
    ]


def _pods() -> list[dict[str, Any]]:
    return [d["spec"]["template"]["spec"] for d in _docs() if d["kind"] == "Deployment"]


def _containers() -> list[dict[str, Any]]:
    return [c for pod in _pods() for c in pod["containers"] + pod.get("initContainers", [])]


def test_the_cluster_listens_on_127_0_0_1_only_with_a_pinned_k3s() -> None:
    cluster = yaml.safe_load((K8S / "cluster.yaml").read_text())
    assert cluster["kubeAPI"]["hostIP"] == "127.0.0.1"
    assert [p["port"].split(":")[0] for p in cluster["ports"]] == ["127.0.0.1"] * len(
        cluster["ports"]
    )
    assert PINNED.match(cluster["image"]) and not cluster["image"].endswith(":latest")


def test_every_image_is_pinned_and_the_app_image_is_the_compose_one() -> None:
    compose = yaml.safe_load(COMPOSE.read_text())
    console_image = compose["services"]["console"]["image"]
    for container in _containers():
        image = container["image"]
        assert PINNED.match(image) and not image.endswith(":latest"), image
        if image.startswith("netops-"):
            assert image == console_image  # imported by `make k8s-up`, never pulled
            assert container["imagePullPolicy"] == "Never"


@pytest.mark.parametrize("field", ["limits", "requests"])
def test_every_container_has_a_memory_cap(field: str) -> None:
    containers = _containers()
    assert containers
    assert all(c["resources"][field]["memory"] for c in containers)


def test_no_secret_lives_in_a_file() -> None:
    assert not [d for d in _docs() if d["kind"] == "Secret"]
    for container in _containers():
        for env in container.get("env", []):
            assert not SECRET_NAME.search(env["name"]), env["name"]  # from the Secret only


def test_pods_run_as_non_root_without_an_api_token() -> None:
    for pod in _pods():
        assert pod["automountServiceAccountToken"] is False
        assert pod["securityContext"]["runAsNonRoot"] is True
    for container in _containers():
        assert container["securityContext"]["allowPrivilegeEscalation"] is False
        assert container["securityContext"]["capabilities"]["drop"] == ["ALL"]


def test_the_console_service_pins_a_client_to_one_replica() -> None:
    [service] = [d for d in _docs() if d["kind"] == "Service"]
    assert service["spec"]["sessionAffinity"] == "ClientIP"  # Streamlit's login is per websocket
    [console] = [
        d for d in _docs() if d["kind"] == "Deployment" and d["metadata"]["name"] == "console"
    ]
    assert console["spec"]["replicas"] == 2


def _one(kind: str, name: str) -> dict[str, Any]:
    [doc] = [d for d in _docs() if d["kind"] == kind and d["metadata"]["name"] == name]
    return doc


def test_keda_scales_the_worker_from_1_to_its_rate_share() -> None:
    """Step 3: at least one worker (the console needs a heartbeat to offer a Draft), at most the
    AGENT_WORKERS each worker's limiter divides the account's rate by (C5); KEDA owns the count."""
    scaler = _one("ScaledObject", "agent-worker")["spec"]
    worker = _one("Deployment", "agent-worker")
    [container] = worker["spec"]["template"]["spec"]["containers"]
    workers = {e["name"]: e["value"] for e in container["env"]}["AGENT_WORKERS"]
    assert scaler["scaleTargetRef"]["name"] == "agent-worker"
    assert scaler["minReplicaCount"] == 1
    assert scaler["maxReplicaCount"] == int(workers)
    assert "replicas" not in worker["spec"]  # a re-apply would undo a scale-up


def test_the_scaler_reads_the_queue_as_readonly_with_its_password_from_the_secret() -> None:
    [trigger] = _one("ScaledObject", "agent-worker")["spec"]["triggers"]
    assert trigger["type"] == "postgresql"
    assert trigger["metadata"]["userName"] == "readonly"
    assert trigger["metadata"]["query"].startswith("SELECT count(*) FROM agent_requests")
    assert "password" not in trigger["metadata"]
    auth = _one("TriggerAuthentication", trigger["authenticationRef"]["name"])
    refs = {r["parameter"]: r for r in auth["spec"]["secretTargetRef"]}
    assert refs["password"]["name"] == "netops-env"
    assert refs["password"]["key"] == "READONLY_PASSWORD"


def test_keda_is_installed_from_a_pinned_release_checked_by_its_digest() -> None:
    make = (K8S.parents[1] / "Makefile").read_text()
    assert re.search(r"^KEDA_VERSION := \d+\.\d+\.\d+$", make, re.MULTILINE)
    assert re.search(r"^KEDA_SHA256 := [0-9a-f]{64}$", make, re.MULTILINE)
    assert "shasum -a 256 -c" in make
