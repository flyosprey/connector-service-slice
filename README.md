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

To sync additional invoices, add more entries to
`fixtures/demo_invoices.json`. Each entry needs a unique `source_id` and the
same `tenant_id`/`source_system` values as the existing fixtures
(`tenant_a`/`source_a`) so it is picked up by the bootstrapped binding. Use a
fresh `SYNC_DB_PATH` (or delete the existing database) so the added invoices
aren't skipped as already-synced.

## Docker

Use `docker compose` to build and run the sync pipeline. If your environment
only has the standalone `docker-compose` binary, the equivalent commands work
the same way:

The `app` and `demo` services bind-mount `./data` from the repo root into
`/app/data`. SQLite creates the persistent database at `./data/sync.db`.
On Linux hosts where Docker runs as root, run `mkdir -p data && chmod 777 data`
before the first run so the non-root container user can write to the directory.

Run the pipeline:

```bash
docker compose run --rm app
```

On first run, `./data/sync.db` is initialized on the host:

```text
scheduled=1 processed=3 exported=3
```

Subsequent runs against the same database perform no duplicate work:

```text
scheduled=0 processed=0 exported=0
```

Run test suite inside container (uses an isolated, ephemeral database path
and never touches `./data`):

```bash
docker compose run --rm test
```

To reset the persisted database, remove the data directory:

```bash
rm -rf data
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