"""Fault classifier: tuning, signature-only baseline, gate, registration (milestone 4, step 4;
specs/05-classification.md).

    python -m models.classify [--data-dir data]
    make classify

The labeled incidents (`evaluation.labels`: the champion detector and the correlator offline,
SYNTHETIC faults and reports) of the training weeks fit `classification.model.Classifier`; each
Optuna trial scores one fit on the validation weeks' incidents, objective: the mislabel rate
(`labels.mislabels`, which alone joins the ground truth, Rule 6). Never the test weeks (Rule 7).
The signature-only baseline (the top candidate's signature as the category) is scored the same
way. MLflow (`EXPERIMENT`): a baseline run, and a study run with one nested run per trial and the
best trial's model, its per-category mislabel rates, and the gate's decision. The gate registers
the best trial as `MODEL`@`ALIAS` only if it mislabels fewer validation incidents than the
baseline and than the champion, if it was scored on the same incidents; a refusal is recorded
on the study run (exit 2, as `make promote`).
"""

from __future__ import annotations

import argparse
import logging
import sys
from dataclasses import asdict, dataclass, fields
from functools import cache
from importlib.resources import files
from pathlib import Path
from typing import get_type_hints

import mlflow
import optuna
import xgboost as xgb
from mlflow import MlflowClient
from mlflow.entities.model_registry import ModelVersion
from pydantic import NonNegativeInt, PositiveFloat, model_validator

from classification import features, model
from common import splits
from common.domain.loader import FrozenModel, read_config
from correlation.config import correlator_version, load_settings
from evaluation import labels
from models import cli, tracking, tune
from models.cli import REFUSED, Verdict
from models.tune import Budget
from producer import data_prep

log = logging.getLogger("models.classify")

EXPERIMENT = "classifier-tuning"
MODEL = tracking.CLASSIFIER  # the registered model; `tracking.ALIAS` marks the champion


class Range(FrozenModel):
    low: float
    high: float
    log: bool = False
    step: PositiveFloat | None = None  # a float searched on a grid from `low` (not with `log`)

    @model_validator(mode="after")
    def _valid(self) -> Range:
        if self.low > self.high or (self.log and self.low <= 0):
            raise ValueError(f"need low <= high (and low > 0 on a log scale): {self}")
        if self.log and self.step is not None:
            raise ValueError(f"a step on a log scale: {self}")
        return self


class Config(FrozenModel):
    seed: NonNegativeInt
    budget: Budget
    search: dict[str, Range]
    first_trials: tuple[dict[str, float], ...] = ()  # tried first (`tune.optimize` `first`)

    @model_validator(mode="after")
    def _every_param(self) -> Config:
        if set(self.search) != {f.name for f in fields(model.Params)}:
            raise ValueError(f"search: one range per classifier parameter {_PARAM_TYPES}")
        ints = {n: r for n, r in self.search.items() if _PARAM_TYPES[n] is int}
        if stepped := [n for n, r in ints.items() if r.step]:
            raise ValueError(f"search: a step only on float parameters, not {stepped}")
        if fractional := [
            n for n, r in ints.items() if not (r.low.is_integer() and r.high.is_integer())
        ]:
            raise ValueError(f"search: whole-number bounds for integer parameters {fractional}")
        for trial in self.first_trials:
            if outside := [
                n for n, v in trial.items() if n not in self.search or not
                self.search[n].low <= v <= self.search[n].high
            ]:  # fmt: skip
                raise ValueError(f"first_trials: not in the search ranges {outside}")
        return self


_PARAM_TYPES = get_type_hints(model.Params)


@cache
def load_config() -> Config:
    return read_config(Config, files("models").joinpath("classify.yaml"))


def suggest(trial: optuna.Trial, search: dict[str, Range]) -> model.Params:
    """One trial's parameters: integers for the int fields of `model.Params`."""
    values: dict[str, float] = {}
    for name, r in search.items():
        if _PARAM_TYPES[name] is int:
            values[name] = trial.suggest_int(name, int(r.low), int(r.high), log=r.log)
        else:
            values[name] = trial.suggest_float(name, r.low, r.high, log=r.log, step=r.step)
    return model.Params(**values)  # type: ignore[arg-type]


def gate(candidate: labels.Mislabels, baseline: labels.Mislabels, incumbent: int | None) -> Verdict:
    """Registered only if the candidate mislabels fewer incidents than the baseline and than
    `incumbent`, the champion's mislabels on the same validation incidents (None: no champion,
    or one scored on other data, which then cannot be compared)."""
    c, b = candidate.overall.wrong, baseline.overall.wrong
    if c >= b:
        return Verdict(False, f"mislabels {c}, not fewer than the signature baseline's {b}")
    if incumbent is not None and c >= incumbent:
        return Verdict(False, f"mislabels {c}, not fewer than the champion's {incumbent}")
    return Verdict(True, f"mislabels {c}, fewer than the signature baseline's {b}")


# Where a classifier was scored: two versions compare only if these tags match.
# The correlator version covers the signatures and settings the features were ranked with;
# the features revision, what the features mean.
_SCORED_ON = (
    "data_snapshot",
    "fault_schedule_fingerprint",
    "train_fault_schedule",
    "detector_version",
    "correlator_version",
    "features_revision",
)
MISLABELS = "validation.mislabels"  # version tags: the gate's counts for the classifier
BASELINE_MISLABELS = "validation.baseline_mislabels"  # and for the signature baseline


def scored_where(version: ModelVersion, tags: dict[str, str]) -> bool:
    """Whether registered `version` was scored where `tags` (`scored_on`) say a run is now."""
    return all(version.tags.get(k) == tags[k] for k in _SCORED_ON)


def incumbent_mislabels(champion: ModelVersion | None, tags: dict[str, str]) -> int | None:
    """The champion's validation mislabels if it was scored where `tags` say this run is, else
    None."""
    if champion is None or not scored_where(champion, tags):
        return None
    return int(champion.tags[MISLABELS])


@dataclass(frozen=True)
class Best:
    trial: int
    classifier: model.Classifier
    mislabels: labels.Mislabels


class Objective:
    """One trial: fit on the training incidents, label the validation ones, count mislabels, log
    a nested run; remember the best trial (the first of equals)."""

    def __init__(self, train: labels.Labeled, validation: labels.Labeled, seed: int) -> None:
        self.train, self.validation, self.seed = train, validation, seed
        self.targets = train.frame[labels.LABEL].to_list()
        self.best: Best | None = None

    def __call__(self, trial: optuna.Trial) -> float:
        params = suggest(trial, load_config().search)
        clf = model.Classifier.fit(self.train.frame, self.targets, params, seed=self.seed)
        found = labels.mislabels(self.validation.frame, clf.predict(self.validation.frame))
        with tracking.start_run(EXPERIMENT, f"xgboost-{trial.number}", nested=True):
            mlflow.set_tag("role", "trial")
            mlflow.log_params(asdict(params))
            mlflow.log_metrics(found.mlflow_metrics())
        if self.best is None or found.overall.wrong < self.best.mislabels.overall.wrong:
            self.best = Best(trial.number, clf, found)
        rate = found.overall.rate
        if rate is None:
            raise ValueError("no validation incidents to score")
        return rate


@dataclass(frozen=True)
class Decision:
    report: str  # Markdown
    registered: bool


def scored_on(
    data_dir: Path, *, train_schedule: str, validation_schedule: str, detector_version: str
) -> dict[str, str]:
    """The run tags that say where a classifier is fitted (the training weeks injected with
    `train_schedule`) and scored (the validation weeks injected with `validation_schedule`, their
    incidents from `detector_version`'s alarms): `_SCORED_ON` and provenance."""
    days = [
        day
        for split in (splits.Split.TRAIN, splits.Split.VALIDATION)
        for day in data_prep.require_processed_days(data_dir, split)
    ]
    return {
        **tracking.validation_tags(data_prep.snapshot(data_dir, days), validation_schedule),
        "train_fault_schedule": train_schedule,
        "detector_version": detector_version,
        "correlator_version": correlator_version(load_settings()),
        "features_revision": str(features.REVISION),
        "synthetic_reports": "yes",
    }


def _training_frames(data_dir: Path) -> tuple[labels.Labeled, labels.Labeled, dict[str, str]]:
    """The labeled training and validation incidents, and the run tags that say where they came
    from. Raises ValueError if the champion detector changed between the two."""
    train = labels.labeled(data_dir, splits.Split.TRAIN)
    validation = labels.labeled(data_dir, splits.Split.VALIDATION)
    if train.champion_version != validation.champion_version:
        raise ValueError("the champion detector changed while labeling: run again")
    tags = scored_on(
        data_dir,
        train_schedule=train.fault_schedule,
        validation_schedule=validation.fault_schedule,
        detector_version=validation.champion_version,
    )
    return train, validation, tags


def run(data_dir: Path) -> Decision:
    """Score the baseline, tune, gate and register (module docstring). Raises ValueError as
    `labels.labeled`, `process.OverBudgetError` (R1) before anything is registered."""
    cfg = load_config()
    train, validation, tags = _training_frames(data_dir)
    baseline = labels.mislabels(validation.frame, model.signature_baseline(validation.frame))
    with tracking.start_run(EXPERIMENT, run_name="signature-baseline"):
        mlflow.set_tags({**tags, "role": "baseline"})
        mlflow.log_metrics(baseline.mlflow_metrics())
    objective = Objective(train, validation, cfg.seed)
    with tracking.start_run(EXPERIMENT, run_name="xgboost") as study_run:
        mlflow.set_tags({**tags, "role": "study"})
        mlflow.log_param("classify", cfg.model_dump_json())
        tune.optimize(
            objective,
            direction="minimize",
            budget=cfg.budget,
            seed=cfg.seed,
            label="classify",
            first=cfg.first_trials,
        )
        best = objective.best
        if best is None:
            raise ValueError("no trial finished within the budget")
        client = MlflowClient()
        current = tracking.champion(client, MODEL)
        verdict = gate(best.mislabels, baseline, incumbent_mislabels(current, tags))
        md = report(baseline, best, verdict)
        mlflow.log_params({**asdict(best.classifier.params), "best_trial": best.trial})
        mlflow.log_metrics(best.mislabels.mlflow_metrics())
        mlflow.log_text(md, "classification.md")
        uri = tracking.log_pyfunc(
            model.ClassifierModel(best.classifier),
            packages=("common", "classification"),  # it imports only `classification.columns`
            # The Linux build: the correlator loads it in its image (macOS installs `xgboost`).
            requirements=(f"xgboost-cpu=={xgb.__version__}",),
        )
        if verdict.promote:
            version_tags = {
                **tags,
                "study": study_run.info.run_id,
                MISLABELS: str(best.mislabels.overall.wrong),
                "validation.incidents": str(best.mislabels.overall.total),
                BASELINE_MISLABELS: str(baseline.overall.wrong),
            }
            replaces = None if current is None else str(current.version)
            version = tracking.register(client, MODEL, uri, version_tags, replaces=replaces)
            mlflow.set_tag("registered_version", version)
        # last: a failure above leaves the run FAILED, never claiming a decision it did not make
        mlflow.set_tag("verdict", "registered" if verdict.promote else "refused")
    return Decision(md, verdict.promote)


def report(baseline: labels.Mislabels, best: Best, verdict: Verdict) -> str:
    """Markdown: mislabels / incidents (rate) per true category and overall, and the verdict."""
    return "\n".join(
        [
            "## Fault classifier vs signature-only baseline "
            "(validation weeks, SYNTHETIC faults and reports)",
            "",
            f"Mislabels / incidents (rate) by true category; the study's best: trial {best.trial}.",
            "",
            *labels.mislabel_table(baseline, best.mislabels),
            "",
            f"**{'Registered' if verdict.promote else 'Not registered'}:** {verdict.reason}.",
            "",
        ]
    )


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawTextHelpFormatter)
    ap.add_argument("--data-dir", type=Path, default=Path("data"))
    args = ap.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
    optuna.logging.set_verbosity(optuna.logging.WARNING)
    try:
        decision = run(args.data_dir)
    except cli.RUN_ERRORS as exc:
        log.error("%s", exc)
        return 1
    sys.stdout.write(decision.report)
    return 0 if decision.registered else REFUSED


if __name__ == "__main__":
    sys.exit(main())
