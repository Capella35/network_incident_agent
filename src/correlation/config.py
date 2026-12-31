"""The correlator's settings (`correlation.yaml`): grouping window, settle time, scoring weights.

Times are gaps in data time between interval starts, counted in telemetry intervals
(`common.telemetry.INTERVAL`, 10 minutes), so offline and streaming correlation of the same
alarms agree. An alarm `k` intervals after an open incident's last alarm joins it if
`k <= window`; the incident settles once data time is more than `settle` intervals past its last
alarm, so with `settle >= window` an alarm the window admits never finds it settled.
"""

from __future__ import annotations

import hashlib
import json
from functools import cache
from importlib.resources import files
from typing import Annotated, Self

from pydantic import Field, NonNegativeInt, PositiveInt, model_validator

from common.domain.loader import FrozenModel, read_config
from common.domain.signatures import load_signatures

# Finite: an infinite weight times a zero term is NaN, and NaN scores sort arbitrarily.
Weight = Annotated[float, Field(ge=0, allow_inf_nan=False)]


class Weights(FrozenModel):
    """Weights of a root candidate's score terms (milestone 3, Step 3)."""

    signature: Weight
    coverage: Weight
    purity: Weight

    @model_validator(mode="after")
    def _not_all_zero(self) -> Self:
        if self.signature + self.coverage + self.purity == 0:
            raise ValueError("at least one weight must be positive: all candidates would tie")
        return self


class Settings(FrozenModel):
    window: PositiveInt  # max gap (intervals) from an incident's last alarm to one that joins
    settle: PositiveInt  # gap (intervals) beyond which an incident takes no more alarms
    weights: Weights
    split: bool  # one incident per cause (milestone 13; `correlation.split`)
    keep_overload: bool  # `split` keeps an overloaded neighbor with a failed node or link (M14)
    battery_lookback: NonNegativeInt  # a battery alarm this long before an outage counts (M15)

    @model_validator(mode="after")
    def _settle_covers_window(self) -> Self:
        # Otherwise an alarm inside the window could find its incident already settled.
        if self.settle < self.window:
            raise ValueError(f"settle ({self.settle}) must be >= window ({self.window})")
        return self


@cache
def load_settings() -> Settings:
    return read_config(Settings, files("correlation").joinpath("correlation.yaml"))


# Bump when grouping or ranking code changes what incidents it makes from the same settings.
# 2: milestone 10, grouping by transport segment. 3: milestone 10, ranking by reachability
# (transport candidates, twins ranked as one). 4: milestone 10 review, footprints tied on score
# keep the candidates' order (deeper first) instead of sorting by cell ID. 8: milestone 11, a site
# that lost service and sent no dying gasp as it did ranks after the links it ties with (5 to 7:
# local builds of this rule, never committed; DECISIONS.md 2026-12-25). 9: milestone 13, an
# incident that one root does not explain is split by cause (`correlation.split`). 10: milestone 14,
# the split keeps an overloaded neighbor with the failed node or link beside it. 11: milestone 15,
# a site that sent a battery alarm before it lost service is not silent.
REVISION = 11


def correlator_version(settings: Settings) -> str:
    """`correlation/<REVISION>-<8 hex of the settings and the fault signatures>`: incidents (and
    their IDs) made by different code, settings or signatures never collide
    (`infra/db/005_incidents.sql`). Any settings change, the scoring weights included, and any
    signature threshold (they decide the ranking) gives new incident IDs; the YAML's `version`
    (its schema) does not count, `REVISION` does."""
    signatures = {  # what ranks: not the description text
        name: [s.predicate, s.thresholds] for name, s in load_signatures().items()
    }
    payload = settings.model_dump_json() + json.dumps(signatures, sort_keys=True)
    digest = hashlib.sha256(payload.encode()).hexdigest()[:8]
    return f"correlation/{REVISION}-{digest}"
