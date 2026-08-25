# Decision Record

## Assumptions

- Python 3.10+ is enough for the exercise.
- SQLite is acceptable for durable local state.
- One source connector and one target connector are sufficient for the slice.
- A fixture-backed source and fake target are enough to demonstrate behavior without external services.

## Trade-offs

- Pydantic adds a little ceremony, but it keeps the models explicit and consistent.
- SQLAlchemy ORM is heavier than raw sqlite3, but it makes the persistence layer easier to extend later.
- Cursor handling is intentionally simple because the exercise focuses on sync behavior, not source API diversity.

## Alternatives considered

- JSON file state: simpler, but weaker for resume and replay.
- Raw sqlite3 access: smaller, but less structured than ORM models.
- Multiple real connectors: more realistic, but too large for a test task.

## Known limitations

- Only one connector pair is implemented.
- No background jobs or queues.
- No production auth or secret storage.
- No real reconciliation dashboard.
- Cursor paging is fixture-friendly rather than source-agnostic.

## Next production improvements

- Add more source and target connectors.
- Move local state to a managed database.
- Add metrics, structured logs, and alerts.
- Add operator tools for replay and reconciliation.
- Support more source cursor shapes and async target responses.

## AI and tool usage

I used AI assistance to structure the slice, check the code, and draft docs.
Generated suggestions were checked against the codebase and corrected where needed.
I verified behavior with the test suite and CLI smoke run.
