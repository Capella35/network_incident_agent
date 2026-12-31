"""Which validation schedule the ground truth is read from (the tuning one or the hold-out)."""

from __future__ import annotations

import json
from pathlib import Path

import pytest

from common import splits
from evaluation import ground_truth
from producer import injector, topology
from tests.factories import SOURCES
from tests.producer.conftest import flat_loads, small_index

VAL = splits.Split.VALIDATION


def _write_meta(data_dir: Path, fingerprint: str) -> None:
    path = injector.ground_truth_path(data_dir / "processed", VAL, injector.load_config())
    path.parent.mkdir(parents=True, exist_ok=True)
    path.touch()
    path.with_suffix(".meta.json").write_text(json.dumps({"fingerprint": fingerprint}))


def test_the_holdout_is_read_inside_its_block_and_the_tuning_schedule_still_named(
    tmp_path: Path,
) -> None:
    _write_meta(tmp_path, "tuning-fp")
    with injector.holdout():
        _write_meta(tmp_path, "holdout-fp")
        assert ground_truth.fingerprint(tmp_path, VAL) == "holdout-fp"
        assert ground_truth.tuning_fingerprint(tmp_path) == "tuning-fp"
        assert ground_truth.schedule_name() == "holdout"
    assert ground_truth.fingerprint(tmp_path, VAL) == "tuning-fp"
    assert ground_truth.schedule_name() == "tuning"


def test_a_schedule_built_in_memory_equals_the_one_read_from_its_file(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    index, loads, cfg = small_index(), flat_loads(), injector.load_config()
    monkeypatch.setattr(topology, "load_index", lambda _processed: index)
    monkeypatch.setattr(injector, "split_loads", lambda *_args, **_kwargs: loads)
    faults = injector.schedule(VAL, index, cfg, loads=loads)
    injector.write_ground_truth(faults, VAL, cfg, tmp_path / "processed", sources=SOURCES)
    assert ground_truth.built(tmp_path, VAL) == ground_truth.read(tmp_path, VAL)
    with injector.validation_seed(900001):
        other = ground_truth.built(tmp_path, VAL)
    assert other.fingerprint != injector.fingerprint(faults)
