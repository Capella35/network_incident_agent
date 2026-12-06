# console/

Streamlit incident console (milestone 4, step 6; `specs/07-human-gate.md`). Agent chat comes with milestone 5.

- `auth.py`: operator logins, scrypt hashes in `CONSOLE_OPERATORS` (`make console-user` prints an entry).
- `actions.py`: the only write path: `lifecycle.yaml` actions in a logged-in operator's name, status + human fields + an `incident_audit` row in one transaction; anything else refused.
- `queries.py`: fixed, parameterized reads as `readonly` (the pages never hold the writer; `console_writer` is opened only for an action); the evidence frame against the seasonal baseline.
- `corrections.py`: `make corrections`: corrected incidents (as `readonly`) → Parquet for a reviewed retrain, round-trip checked.
- `app.py`: the pages (a run's incidents; an incident's labels, root candidates, evidence, alarms, field report, draft slot, actions, audit trail).
