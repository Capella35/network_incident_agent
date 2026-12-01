# 05 — Classification

Labels each incident with **fault category, severity, and owning team**. Built in Milestone 4 (`milestones/milestone-4.md`). Drawn from `PROJECT.md` → What is being built (item 7) and `README.md` → Models; details still open are marked **(M4)**.

## Behavior
- **XGBoost** classifier (`src/classification/model.py`; tuned and registered by `src/models/classify.py`) predicts `fault_category` for each incident (fields in `04-correlation.md`) over the real fault types. **Severity and owning team are derived from the category** by the domain rule (`faults.yaml`; congestion's severity from the root's level, `severity_by_level`), not predicted: the domain fixes them per fault type, and three separate models could disagree with their own category (decided 2026-11-29, DECISIONS.md). Category, severity, and team values come from the domain model (`01-domain-model.md` §4), never literals.
- **`no_fault`** (a false incident) is labeled by a rule, not learned: no signature matches any candidate at a tuned threshold or more. The threshold can be 0, which turns the rule off; on the validation weeks tuning chose 0, because many real incidents match no signature at all (DECISIONS.md 2026-11-30).
- **Features:** blast radius (cells, sites, aggregation nodes affected), topology level of the root node, KPI deltas, onset shape (sudden vs. gradual), time since the last change event, signature predicate results, and TF-IDF features from the noisy report.
- **Constraint check:** a prediction that conflicts with the root level or lacks its change event (`config_push`) is flagged in `label_violations`, not silently shown (`01-domain-model.md` §4); derived severity and team meet their rule by construction.
- Tuned with Optuna on validation weeks (objective: mislabel rate), tracked and registered in MLflow as `classifier@champion` only if it mislabels fewer validation incidents than the signature-only baseline and the current champion, with `classifier_model_version` stored on the incident.
- **Human corrections** from the console (`07-human-gate.md`) are stored as labeled data for the next **reviewed** retrain; retraining is never automatic.

## Noisy reports (synthetic)
Each incident gets a human-style description that is vague and sometimes wrong at first. Templates are synthetic and labeled so. **The test set uses report templates the classifier never saw.** Template design **(M4)**.

## Quality bar
Incident mislabel rate **≤ 10%**, reported per category, on test weeks and unseen report templates (`00-overview.md`, `09-evals.md`).
