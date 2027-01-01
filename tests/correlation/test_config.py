from __future__ import annotations

import re
from typing import Any

import pytest
from pydantic import ValidationError

from correlation import config
from correlation.config import Settings, load_settings

WEIGHTS = {"signature": 1.0, "coverage": 0.5, "purity": 0.0}


def test_shipped_settings_load() -> None:
    load_settings()


@pytest.mark.parametrize(
    ("overrides", "message"),
    [
        ({"settle": 1, "window": 2}, "settle (1) must be >= window (2)"),
        ({"weights": {"signature": 0, "coverage": 0, "purity": 0}}, "at least one weight"),
        ({"weights": {**WEIGHTS, "purity": -1}}, "greater than or equal to 0"),
        ({"weights": {**WEIGHTS, "signature": float("inf")}}, "finite number"),
    ],
)
def test_bad_settings_are_refused(overrides: dict[str, Any], message: str) -> None:
    with pytest.raises(ValidationError, match=re.escape(message)):
        Settings(
            **{
                "window": 1,
                "settle": 6,
                "weights": WEIGHTS,
                "split": True,
                "keep_overload": True,
                "battery_lookback": 24,
                **overrides,
            }
        )


def test_a_signature_change_gives_a_new_correlator_version(monkeypatch: pytest.MonkeyPatch) -> None:
    """Signature thresholds decide the ranking, so incidents ranked under other signatures get
    other IDs (and the classifier gate does not compare across them)."""
    settings = load_settings()
    before = config.correlator_version(settings)
    assert re.fullmatch(r"correlation/\d+-[0-9a-f]{8}", before)
    sigs = config.load_signatures()
    push = sigs["config_push"]
    changed = {
        **sigs,
        "config_push": push.model_copy(
            update={"thresholds": {**push.thresholds, "alarm_lag_max_intervals": 1.0}}
        ),
    }
    monkeypatch.setattr(config, "load_signatures", lambda: changed)
    assert config.correlator_version(settings) != before
