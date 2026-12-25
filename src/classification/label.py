"""Labeling ranked incidents with a fitted classifier (milestone 4, step 5): the one path the
streaming correlator (`correlation.service`) and its parity check (`evaluation.correlate_check`)
both take, so streamed and offline labels agree exactly.

Milestone 11 (B-variant): a classifier label that breaks a domain constraint gives way to the
signature-only baseline's (`classification.model.constraint_fallback`); the label records which.

Features come from each incident's own inputs (`classification.features`: the evidence its
ranking used, the change log, the SYNTHETIC field reports); no ground truth (Rule 6).
"""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass
from typing import Any, ClassVar

from classification import columns
from classification import features as incident_features
from classification.model import Classifier, constraint_fallback, signature_baseline
from common.reports import FieldReport
from correlation.pipeline import Correlated
from correlation.rank import Inputs


@dataclass(frozen=True)
class Labeler:
    """The classifier incidents are labeled with, and its version as stored (`classifier/4`,
    `common.alarms.model_version`)."""

    classifier: Classifier
    version: str


@dataclass(frozen=True)
class Label:
    """An incident's labels (`classification.model.LABELED`: the classifier's, or the signature
    baseline's where the classifier's breaks a constraint) and the classifier version."""

    # Its Postgres `incidents` columns, in field order (`row`, `of_row`).
    STORED: ClassVar[tuple[str, ...]] = (
        "fault_category", "severity", "owning_team", "classifier_confidence",
        "label_violations", "classifier_model_version", "label_source",
    )  # fmt: skip

    category: str
    severity: str | None
    team: str | None
    confidence: float | None
    violations: tuple[str, ...]
    classifier_version: str
    source: str  # `columns.FROM_CLASSIFIER` or `FROM_SIGNATURE`

    def row(self) -> tuple[Any, ...]:
        """The `STORED` column values."""
        return (
            self.category,
            self.severity,
            self.team,
            self.confidence,
            list(self.violations),
            self.classifier_version,
            self.source,
        )

    @classmethod
    def of_row(cls, row: Sequence[Any]) -> Label | None:
        """The label stored as `row` (`STORED` values); None for an unlabeled incident."""
        category, severity, team, confidence, violations, version, source = row
        if version is None:
            return None
        return cls(category, severity, team, confidence, tuple(violations), version, source)


UNLABELED: tuple[Any, ...] = (None, None, None, None, [], None, None)  # `STORED` of no label


@dataclass(frozen=True)
class Labeled:
    """An incident ready to write: grouped and ranked, its report text attached (None: no
    report), labeled (None: no classifier)."""

    correlated: Correlated
    reported_description: str | None
    label: Label | None


def label(
    ranked: Sequence[tuple[Correlated, Inputs]],
    reports: Sequence[FieldReport],
    labeler: Labeler | None,
) -> list[Labeled]:
    """Each ranked incident with its report text and labels: features from the incident's own
    inputs, then one prediction for all, with the constraint fallback."""
    rows = incident_features.to_frame(
        [incident_features.incident_features(c, i, reports) for c, i in ranked]
    )
    texts = rows[columns.REPORT_TEXT].to_list()
    labels: Sequence[Label | None] = [None] * len(ranked)
    if labeler is not None:
        labels = [
            Label(
                r[columns.CATEGORY],
                r[columns.SEVERITY],
                r[columns.TEAM],
                r[columns.CONFIDENCE],
                tuple(r[columns.VIOLATIONS]),
                labeler.version,
                r[columns.LABEL_SOURCE],
            )
            for r in constraint_fallback(
                labeler.classifier.predict(rows), signature_baseline(rows)
            ).iter_rows(named=True)
        ]
    return [
        Labeled(c, text or None, lab)
        for (c, _), text, lab in zip(ranked, texts, labels, strict=True)
    ]
