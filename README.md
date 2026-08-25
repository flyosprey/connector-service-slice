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

## Run the demo sync

```bash
uv run python main.py
```

Optional:

```bash
SYNC_DB_PATH=./invoice-sync.db uv run python main.py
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

Retry limits still apply. In queued `WorkerService` runs, exhausted attempts
remain retryable and are persisted/emitted through telemetry. In direct
`sync_tenant()` calls, the final retryable error is re-raised without ledger
or metrics persistence.

## Direct sync_tenant demo

Run one `sync_tenant()` demo pass against a persistent SQLite file:

```bash
SYNC_DB_PATH=./sync-prod-like.db uv run python main.py
```

Run the Ops API against the same state file:

```bash
SYNC_DB_PATH=./sync-prod-like.db uv run uvicorn main:create_api_app --factory --host 127.0.0.1 --port 8000
```

## Ops API usage

Trace one invoice timeline:

```bash
curl "http://127.0.0.1:8000/ops/trace?tenant_id=tenant_a&source_system=source_a&source_invoice_id=inv_1&target_system=target_a"
```

Request a scoped invoice replay and view the current timeline:

```bash
curl -X POST "http://127.0.0.1:8000/ops/replay/invoice" \
  -H "content-type: application/json" \
  -d '{"tenant_id":"tenant_a","source_system":"source_a","source_invoice_id":"inv_1","target_system":"target_a","semantic_version":"v1"}'
```

This endpoint acknowledges the scoped replay request and returns the current
timeline; it does not enqueue or execute a replay.

Run reconciliation in a cursor window:

```bash
curl -X POST "http://127.0.0.1:8000/ops/reconcile/window" \
  -H "content-type: application/json" \
  -d '{"tenant_id":"tenant_a","source_system":"source_a","target_system":"target_a","start_cursor":"0","end_cursor":"100"}'
```

## Environment variables

- `SYNC_DB_PATH`: SQLite database path shared by sync and Ops API processes.  
  Default: `sync.db`

## What this slice covers

- Pydantic invoice normalization
- SQLite-backed checkpoint and mapping storage
- Scheduler-driven work planning and worker execution
- Connector abstractions plus fixture/fake adapters
- Tenant-scoped sync with idempotent replay
- Ops API trace, replay, and reconciliation flows
- Retryable export failures with telemetry

## What is intentionally not covered

- Real external APIs
- Distributed queue infrastructure or managed worker orchestration
- Production auth/secrets for the Ops API
- Full reconciliation UI or dashboard
- Horizontal scale beyond SQLite's single-writer model
