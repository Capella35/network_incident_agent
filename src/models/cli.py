"""What the models and evaluation command lines report as a one-line error (exit 1) instead of
a traceback. Kept out of `models.tracking`, which logged models unpickle from: it must not pull
in `producer` (not shipped with a model). Also what a gate CLI decides and exits with."""

from __future__ import annotations

from dataclasses import dataclass

import mlflow

from common.process import OverBudgetError
from producer.replay import ReplayError

RUN_ERRORS = (
    FileNotFoundError,
    ValueError,
    OverBudgetError,
    ReplayError,
    mlflow.exceptions.MlflowException,
)

REFUSED = 2  # exit code when a gate refuses (1: the run failed)


class RefusedError(Exception):
    """The run is not allowed (e.g. the test weeks without `--final-eval`, Rule 7): exit
    `REFUSED`."""


@dataclass(frozen=True)
class Verdict:
    promote: bool
    reason: str
