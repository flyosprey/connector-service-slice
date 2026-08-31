# Invoice Sync Exercise

Small Python + SQLite exercise that syncs invoices from a fixture source into a fake target accounting system.

## Setup

```bash
uv sync --extra test
```

## Run tests

```bash
uv run pytest -q
```

## Run the local durable pipeline

```bash
uv run python main.py
```

## Or the local demonstration flow script

```bash
uv run python demo_lifecycle.py
```

Optional:

```bash
SYNC_DB_PATH=./invoice-sync.db uv run python main.py
```

`main.py` initializes the SQLite schema, bootstraps the local
`tenant_a`/`source_a`/`target_a` fixture configuration, schedules one work
item initially, and drains the durable `WorkerService` pipeline as workers
chain across all three fixture invoices one page at a time. With a fresh
database it prints:

```text
scheduled=1 processed=3 exported=3
```

The final checkpoint records that the fixture source is exhausted. Reusing the
same database therefore performs no source work and prints:

```text
scheduled=0 processed=0 exported=0
```

## Retry behavior

Connectors should raise `RateLimitSyncError` when an upstream API returns
HTTP 429.

The retry policy accepts `Retry-After` in either supported format:

- delta-seconds, such as `120`
- RFC 7231 HTTP-date, such as `Wed, 21 Oct 2015 07:28:00 GMT`

When the server provides a valid future delay, that delay takes precedence
over local backoff. Missing, invalid, or expired values fall back to the
existing exponential jittered backoff.

Retry limits still apply. `main.py` uses queued `WorkerService` runs, where
exhausted attempts remain retryable and are persisted/emitted through
telemetry. `sync_tenant()` remains available as a lower-level direct helper,
but `main.py` does not call it; direct callers receive the final retryable
error without ledger or metrics persistence.

## Environment variables

- `SYNC_DB_PATH`: SQLite database path used by the local sync process.
  Default: `sync.db`

## What this slice covers

- Pydantic invoice normalization
- SQLite-backed checkpoint and mapping storage
- Scheduler-driven work planning and worker execution
- Connector abstractions plus fixture/fake adapters
- Tenant-scoped sync with idempotent replay
- Retryable export failures with telemetry

## What is intentionally not covered

- Real external APIs
- Distributed queue infrastructure or managed worker orchestration
- Full reconciliation UI or dashboard
- Horizontal scale beyond SQLite's single-writer model
