# classification

Labels each incident with a fault category (milestone 4; `specs/05-classification.md`).

- `features.py`: one feature row per incident from the correlator's incident and ranking, its evidence window, the change log and the attached field reports (SYNTHETIC). Never ground truth (Rule 6); labels are joined in `src/evaluation/labels.py`, for training only.
