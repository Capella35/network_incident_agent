# correlation/

Topology graph, alarm grouping into incidents, and root-node ranking (Milestone 3).

- `config.py`: the correlator's settings (`correlation.yaml`).

Never reaches `evaluation`, even indirectly, and never imports the fault injector directly (Rule 6; `tests/test_import_boundaries.py`). Incident tables: `infra/db/005_incidents.sql`.
