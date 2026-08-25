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
SYNC_DB_PATH=/tmp/invoice-sync.db uv run python main.py
```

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
