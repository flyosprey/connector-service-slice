# Invoice Sync Exercise Design

## Scope

Build a small Python + SQLite integration slice that syncs invoices from one source connector to one target connector.
The slice must show normalization, validation, idempotent export, incremental sync, tenant isolation, traceability, and safe resume after failure.

## Architecture

The app is split into four layers:

1. **Connectors**: source and target adapters that speak in connector-specific shapes.
2. **Domain**: a unified invoice model plus validation rules.
3. **Sync engine**: orchestration for fetch, normalize, validate, dedupe, export, and checkpoint updates.
4. **Storage**: SQLite repositories for tenants, checkpoints, source-target mappings, and sync run logs.

Connector-specific behavior stays in the connector layer.
Shared logic such as idempotency, retry decisions, and resume behavior stays in the sync engine.

## Data flow

1. Load tenant context.
2. Read the tenant's last checkpoint from SQLite.
3. Fetch invoices from the source connector.
4. Normalize source payloads into the unified invoice model.
5. Validate the normalized invoice.
6. Skip already exported invoices using stored mappings and a deterministic idempotency key.
7. Export new invoices to the target connector.
8. Persist source-to-target traceability and advance the checkpoint only after success.

If export fails, the checkpoint does not advance.
That makes the run safe to retry.

## Error handling

Errors are classified into:

- **Retryable**: timeouts, rate limits, temporary upstream outages.
- **Permanent**: invalid payloads, schema mismatches, non-recoverable connector errors.
- **Conflict/duplicate**: the invoice already exists in the target or mapping store.

The sync engine decides the action:

- retry retryable errors with backoff,
- stop on permanent errors,
- skip conflicts if the mapping already proves the invoice was exported.

## Storage model

SQLite stores:

- tenants,
- checkpoints per tenant and connector pair,
- source invoice to target record mappings,
- sync run audit rows.

The unified model stays in code so it can be tested without persistence.

## Testing strategy

Tests cover the highest-risk behaviors:

- source normalization,
- validation,
- tenant isolation,
- duplicate prevention,
- incremental resume,
- retryable vs permanent error classification,
- traceability from source invoice to target record.

One happy-path sync test is enough for the exercise, with focused edge-case tests around the failure modes above.

## Assumptions

- Python is the implementation language.
- SQLite is acceptable for durable exercise state.
- Only one source connector and one target connector are needed for the slice.
- The source connector can be a small in-memory or fixture-backed adapter.
- The target connector can be a fake adapter that simulates idempotency and conflict behavior.

## Trade-offs

SQLite adds a little more setup than JSON files, but it makes checkpointing and replay realistic.
Keeping only one source and one target connector reduces breadth, but it keeps the exercise finishable and easy to explain.
The unified model is intentionally small so normalization logic stays understandable.

## Alternatives considered

1. **JSON/file-backed state**: simpler, but weaker for resume and reconciliation.
2. **Queue-based worker system**: more production-like, but too large for a test task.
3. **Multiple real connectors**: better coverage, but unnecessary for the requested slice.

## Known limitations

- Only one connector pair is implemented.
- No background worker or queue.
- No full reconciliation dashboard.
- No production authentication or secrets manager.
- No asynchronous target completion handling beyond a simple simulated path.

## Next production improvements

- Add more source and target connectors.
- Move SQLite state to a proper database service.
- Add real observability: metrics, structured logs, alerts, and dead-letter handling.
- Add connector capability discovery and versioned schema mapping.
- Add reconciliation jobs and operator replay tools.

## AI and tool usage

AI assistance may be used to draft and refine the implementation, tests, and documentation.
Any generated suggestion should be checked against the code and either accepted, adjusted, or rejected explicitly.
Verification should be done by running the targeted tests and checking the resulting behavior against the exercise requirements.
