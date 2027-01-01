# evaluation/

Matching incidents to ground truth, metrics, and results report. The only package that reads the
ground-truth fault log (Rule 6, `tests/test_import_boundaries.py`).

- `ground_truth.py`: reads the SYNTHETIC fault schedule `make inject` wrote, with its fingerprint.
- `metrics.py`: provisional M2 incident grouping, matching (± 1 interval, shared cell), grading (one fault per incident, or unclear), detection
  rate, Kaplan-Meier median delay with CI, false incidents per day.
- `many_schedules.py`: `make many-schedules`: two versions of the correlator and classifier on 160
  SYNTHETIC validation schedules, graded per fault and per label (Milestones 13 to 15); `overload_check.py` checks that injected congestion is real; `pooled_bars.py` adds Milestone
  11's bars up over them.
- `report.py`: `make evaluate`: scores validation days with the z-score baseline at a threshold,
  renders the Markdown report, logs it with metrics and per-fault outcomes to MLflow.
