# correlation/

Topology graph, alarm grouping into incidents, and root-node ranking (Milestone 3).

- `config.py`: the correlator's settings (`correlation.yaml`) and their version string.
- `group.py`: alarms → incidents (same run, detector version and aggregation node; gap ≤ `window`), deterministic incident IDs.
- `split.py`: an incident no single root explains → one incident per cause (Milestone 13); beside a failed node or link, an overloaded part stays (Milestone 14).
- `rank.py`: ranked root candidates of an incident, ties ordered by SYNTHETIC power messages (Milestones 11, 15); `evidence.py`: the KPI evidence they are scored on.
- `pipeline.py`: all of it offline; `service.py`: the streaming correlator (Kafka → Postgres), the same functions; an incident is stored at its first alarm and updated until final (Milestone 16).

Never reaches `evaluation`, even indirectly, and never imports the fault injector directly (Rule 6; `tests/test_import_boundaries.py`). Incident tables: `infra/db/005_incidents.sql`, `020_open_incidents.sql`.
