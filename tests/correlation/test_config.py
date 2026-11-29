from __future__ import annotations

import re
from typing import Any

import pytest
from pydantic import ValidationError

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
        Settings(**{"window": 1, "settle": 6, "weights": WEIGHTS, **overrides})
