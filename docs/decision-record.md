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
- Rate limits are represented with `RateLimitSyncError` so connector adapters can pass HTTP 429 and `Retry-After` details through the shared retry policy.
- `Retry-After` accepts both delta-seconds and RFC 7231 HTTP-date values.
- A valid server delay overrides local backoff, while missing, invalid, or expired values fall back to exponential jittered backoff.
- Retry limits still apply: queued `WorkerService` runs persist exhausted attempts as retryable and emit telemetry, while direct `sync_tenant()` calls re-raise the final retryable error without ledger or metrics persistence.

## Alternatives considered

- JSON file state: simpler, but weaker for resume and replay.
- Raw sqlite3 access: smaller, but less structured than ORM models.
- Multiple real connectors: more realistic, but too large for a test task.

## Known limitations

- Only one connector pair is implemented.
- No distributed queue or managed worker platform.
- No production auth or secret storage.
- No real reconciliation dashboard.
- Cursor paging is fixture-friendly rather than source-agnostic.

## Operational limitations

- Telemetry counters are in-memory process state; they reset on restart and are not yet exported to Prometheus/OpenTelemetry.
- Structured transition logs depend on runtime logging configuration and are not shipped to a central sink by default.
- SQLite remains single-writer oriented, so concurrent worker scale is intentionally bounded for this slice.
- Ops API endpoints are operational controls without auth in this exercise and must not be internet-exposed as-is.

## Next production improvements

- Add more source and target connectors.
- Move local state to a managed database.
- Harden and export the existing in-memory metrics and structured logs, plus alerts.
- Implement actual replay execution beyond the current acknowledge-and-return-timeline endpoint, while retaining reconciliation improvements if appropriate.
- Support more source cursor shapes and async target responses.

## Alerting and SLO notes

- Suggested availability SLO for the core loop: **successful terminalization of scheduled work items within the agreed sync window**.
- Alert on sustained growth of `sync_transition_retryable_total` and any non-zero `sync_transition_verification_needed_total`.
- Alert when `sync_transition_final_failed_total` crosses a tenant-defined threshold in a rolling window.
- Track exported throughput with `sync_transition_exported_total` and compare against scheduler enqueue rate to detect backlog risk.

## AI and tool usage

I used AI assistance to structure the slice, check the code, and draft docs.
Generated suggestions were checked against the codebase and corrected where needed.
I verified behavior with the test suite and CLI smoke run.
