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

## Production-like run

Run one worker-style sync pass against a persistent SQLite file:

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

Replay one invoice scope:

```bash
curl -X POST "http://127.0.0.1:8000/ops/replay/invoice" \
  -H "content-type: application/json" \
  -d '{"tenant_id":"tenant_a","source_system":"source_a","source_invoice_id":"inv_1","target_system":"target_a","semantic_version":"v1"}'
```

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
- Connector abstractions plus fixture/fake adapters
- Tenant-scoped sync with idempotent replay
- Retryable export failures

## What is intentionally not covered

- Real external APIs
- Background workers or queues
- Production auth/secrets
- Full reconciliation UI
