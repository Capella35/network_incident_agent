"""The fault classifier (milestone 4, step 4; specs/05-classification.md).

Labels an incident's feature row (`classification.features`) with a fault category, severity,
owning team, confidence and the constraints the label breaks. Never ground truth (Rule 6): it is
fitted on labels handed in by training code (`models.classify`).

- **Category:** XGBoost (softmax over the real fault types, from `common.domain`) on the numeric
  features plus TF-IDF of the SYNTHETIC report text, fitted on the training text only. Every real
  type is a class even with no training example (congestion on the training weeks): it keeps a
  share of the probability and can still win. A false incident is labeled "nothing wrong" by a
  rule, not learned (the training weeks hold none; DECISIONS.md 2026-11-30): when no fault type's
  signature matches any candidate at `no_fault_below` or more (0: the rule is off).
- **Confidence:** the winning class's probability; for the rule's label, 1 - the best match.
- **Severity and team** follow from the category by the domain rule (`faults.yaml`), so they
  always meet it; a severity that depends on the root's level (congestion) is taken at the top
  candidate's level.
- **Constraint check** (`specs/01-domain-model.md` §4): a label that does not fit the root's
  level or lacks its change event is kept and its violations listed, never hidden. A change
  event counts when the features saw one (`change_seen`: on an incident's site within the
  evidence lookback, as streaming holds it, whether a decline followed or not).
- **Constraint fallback** (milestone 11, B-variant; `constraint_fallback`): an incident whose
  classifier label breaks a constraint takes the signature-only baseline's label instead, and
  `label_source` says which one it carries.
"""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass
from typing import Any

import numpy as np
import pandas as pd
import polars as pl
import xgboost as xgb
from mlflow.pyfunc.model import PythonModel
from numpy.typing import NDArray
from sklearn.feature_extraction.text import TfidfVectorizer

from classification import columns as col
from common.domain import load_domain
from common.domain.loader import Fault

OUTPUT = pl.Schema(
    {
        col.KEY: pl.String(),
        col.CATEGORY: pl.String(),
        col.SEVERITY: pl.String(),
        col.TEAM: pl.String(),
        col.CONFIDENCE: pl.Float64(),
        col.VIOLATIONS: pl.List(pl.String),
    }
)


LABELED = pl.Schema({**OUTPUT, col.LABEL_SOURCE: pl.String()})  # `constraint_fallback`'s rows


@dataclass(frozen=True)
class Params:
    """What a fit takes; tuned by `models.classify` (search ranges in `classify.yaml`)."""

    max_depth: int
    n_rounds: int
    learning_rate: float
    min_child_weight: float
    max_tfidf_terms: int  # 0: the report text is not used
    no_fault_below: float  # best signature match under this: "nothing wrong"


def violations(fault: Fault, root_level: str, *, has_change: bool) -> list[str]:
    """The consistency constraints (module docstring) labeling `fault` at a `root_level` root
    breaks; none for the "nothing wrong" label."""
    found = []
    if fault.is_real and root_level not in fault.root_levels:
        found.append(f"{fault.name} is not rooted at a {root_level}")
    if fault.needs_change_event and not has_change:
        found.append(f"{fault.name} without a change event on an affected site before onset")
    return found


def label_rows(
    frame: pl.DataFrame, categories: Sequence[str], confidence: Sequence[float | None]
) -> pl.DataFrame:
    """`OUTPUT` rows for `frame`'s incidents labeled `categories`: severity and team by the
    domain rule, then the constraint check."""
    domain = load_domain()
    rows = []
    for row, category, conf in zip(
        frame.iter_rows(named=True), categories, confidence, strict=True
    ):
        fault, level = domain.fault(category), row[col.ROOT_LEVEL]
        severity = fault.severity_at(level)
        has_change = bool(row[col.CHANGE_SEEN])
        rows.append(
            {
                col.KEY: row[col.KEY],
                col.CATEGORY: category,
                col.SEVERITY: None if severity is None else str(severity),
                col.TEAM: fault.team,
                col.CONFIDENCE: conf,
                col.VIOLATIONS: violations(fault, level, has_change=has_change),
            }
        )
    return pl.DataFrame(rows, schema=OUTPUT, orient="row")


def signature_baseline(frame: pl.DataFrame) -> pl.DataFrame:
    """The signature-only baseline: the top candidate's best-matching signature as the category
    ("nothing wrong" if none matches); no confidence."""
    nothing = load_domain().no_fault()
    categories = [s or nothing for s in frame[col.ROOT_SIGNATURE].to_list()]
    return label_rows(frame, categories, [None] * frame.height)


def constraint_fallback(classified: pl.DataFrame, baseline: pl.DataFrame) -> pl.DataFrame:
    """`LABELED` rows: each incident's `classified` label (`OUTPUT`), or its `baseline` label
    (`signature_baseline`) where the classified one breaks a domain constraint, with
    `LABEL_SOURCE` saying which. Raises ValueError unless both hold the same incidents in the
    same order."""
    if classified[col.KEY].to_list() != baseline[col.KEY].to_list():
        raise ValueError("the classified and baseline labels are not for the same incidents")
    rows = [
        {**b, col.LABEL_SOURCE: col.FROM_SIGNATURE}
        if c[col.VIOLATIONS]
        else {**c, col.LABEL_SOURCE: col.FROM_CLASSIFIER}
        for c, b in zip(
            classified.iter_rows(named=True), baseline.iter_rows(named=True), strict=True
        )
    ]
    return pl.DataFrame(rows, schema=LABELED, orient="row")


class Classifier:
    """A fitted classifier (module docstring). It keeps the feature columns and categories it was
    fitted with; severity, team and the constraints come from the domain model when it labels."""

    def __init__(
        self,
        params: Params,
        *,
        booster: xgb.Booster,
        vectorizer: TfidfVectorizer | None,
        numeric: list[str],
        categories: list[str],
    ) -> None:
        self.params, self.booster, self.vectorizer = params, booster, vectorizer
        self.numeric, self.categories = numeric, categories

    @classmethod
    def fit(
        cls, frame: pl.DataFrame, targets: Sequence[str], params: Params, *, seed: int
    ) -> Classifier:
        """Fit on `frame` (`features.frame`) labeled `targets`; "nothing wrong" rows are left
        out (the rule labels those). Raises ValueError if no real fault row is left."""
        categories = load_domain().real_faults()
        keep = [t in categories for t in targets]
        rows = frame.filter(pl.Series(keep))
        if rows.is_empty():
            raise ValueError("no incident with a real fault type to train on")
        y = np.array([categories.index(t) for t, k in zip(targets, keep, strict=True) if k])
        vectorizer = _fit_vectorizer(rows[col.REPORT_TEXT].to_list(), params.max_tfidf_terms)
        numeric = col.columns()
        x = _matrix(rows, numeric, vectorizer)
        settings = {
            "objective": "multi:softprob",
            "num_class": len(categories),
            "max_depth": params.max_depth,
            "eta": params.learning_rate,
            "min_child_weight": params.min_child_weight,
            "seed": seed,
            "nthread": 1,  # one thread: the same trees and probabilities every run
        }
        booster = xgb.train(settings, xgb.DMatrix(x, label=y), num_boost_round=params.n_rounds)
        return cls(
            params, booster=booster, vectorizer=vectorizer, numeric=numeric, categories=categories
        )

    def predict(self, frame: pl.DataFrame) -> pl.DataFrame:
        """`OUTPUT` rows for `frame`'s incidents, in its order."""
        if frame.is_empty():
            return pl.DataFrame(schema=OUTPUT)
        proba = self.booster.predict(xgb.DMatrix(_matrix(frame, self.numeric, self.vectorizer)))
        match = frame.select(
            pl.max_horizontal(col.match_column(c) for c in self.categories)
        ).to_series()
        nothing = load_domain().no_fault()
        categories, confidence = [], []
        for p, best in zip(proba, match.to_list(), strict=True):
            if best < self.params.no_fault_below:
                categories.append(nothing)
                confidence.append(1.0 - best)
            else:
                categories.append(self.categories[int(np.argmax(p))])
                confidence.append(float(np.max(p)))
        return label_rows(frame, categories, confidence)


def _fit_vectorizer(texts: list[str], max_terms: int) -> TfidfVectorizer | None:
    """TF-IDF over `texts` with at most `max_terms` terms; None if 0 or no text has a term."""
    if max_terms == 0:
        return None
    vectorizer = TfidfVectorizer(max_features=max_terms)
    try:
        vectorizer.fit(texts)
    except ValueError:  # sklearn: "empty vocabulary" (no report has a word)
        return None
    return vectorizer


def _matrix(
    frame: pl.DataFrame, numeric: list[str], vectorizer: TfidfVectorizer | None
) -> NDArray[np.float64]:
    """Numeric features (null as NaN: XGBoost's missing value), then the TF-IDF terms."""
    x = frame.select(numeric).cast(pl.Float64).fill_null(float("nan")).to_numpy()
    if vectorizer is None:
        return x
    text = vectorizer.transform(frame[col.REPORT_TEXT].to_list()).toarray()
    return np.hstack([x, text])


class ClassifierModel(PythonModel):
    """The MLflow pyfunc form: pandas feature rows (`features.frame`) in, `OUTPUT` out."""

    def __init__(self, classifier: Classifier) -> None:
        self.classifier = classifier

    def predict(
        self, context: Any, model_input: pd.DataFrame, params: dict[str, Any] | None = None
    ) -> pd.DataFrame:
        return self.classifier.predict(pl.from_pandas(model_input)).to_pandas()
