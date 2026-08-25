# Invoice Sync Production Core Reliability Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Upgrade the current invoice sync slice into a production-ready core-reliability system with exactly-once export guarantees, resilient retries, replay safety, and operator traceability.

**Architecture:** Keep connector calls in connector adapters, reliability state transitions in a ledger/state-machine service, and durability in relational tables accessed via SQLAlchemy. Add a scheduler/worker split plus a small Ops API for trace/replay/reconciliation, with tenant-scoped keys enforced in all workflows.

**Tech Stack:** Python 3.10+, uv, Pydantic, SQLAlchemy, FastAPI, pytest

---

## File structure

- `pyproject.toml` — project deps and tooling config.
- `invoice_sync/domain.py` — unified invoice model and normalization helpers.
- `invoice_sync/errors.py` — retryable/permanent/ambiguous error taxonomy.
- `invoice_sync/connectors.py` — source/target connector interfaces and adapters.
- `invoice_sync/storage.py` — SQLAlchemy models and DB session factory.
- `invoice_sync/ledger.py` — idempotency ledger state machine and transitions.
- `invoice_sync/scheduler.py` — tenant run planning and work-item enqueueing.
- `invoice_sync/worker.py` — queue consumer + page processing orchestration.
- `invoice_sync/reconcile.py` — reconciliation drift detection.
- `invoice_sync/ops_api.py` — trace/replay/reconciliation endpoints.
- `invoice_sync/telemetry.py` — structured logging and metrics emitters.
- `tests/test_ledger.py` — ledger state-transition tests.
- `tests/test_worker.py` — worker retry/replay/checkpoint tests.
- `tests/test_scheduler.py` — scheduling and tenant isolation tests.
- `tests/test_reconcile.py` — drift detection tests.
- `tests/test_ops_api.py` — API-level trace/replay/reconcile tests.
- `README.md` — local/prod-like run instructions.
- `docs/decision-record.md` — updated trade-offs and prod limitations.

---

### Task 1: Introduce production dependencies and reliability schema

**Files:**
- Modify: `pyproject.toml`
- Modify: `invoice_sync/storage.py`
- Create: `tests/test_storage_schema.py`

- [ ] **Step 1: Write the failing test**

```python
from invoice_sync.storage import Base


def test_reliability_tables_exist():
    expected = {
        "tenants",
        "integration_bindings",
        "sync_checkpoints",
        "idempotency_ledger",
        "invoice_mappings",
        "sync_runs",
        "sync_attempts",
        "reconciliation_drifts",
        "work_items",
    }
    actual = set(Base.metadata.tables.keys())
    assert expected.issubset(actual)
```

- [ ] **Step 2: Run test to verify it fails**

Run: `uv run pytest tests/test_storage_schema.py::test_reliability_tables_exist -v`

Expected: FAIL because new ORM tables are not defined.

- [ ] **Step 3: Write minimal implementation**

```python
class TenantRow(Base):
    __tablename__ = "tenants"
    id: Mapped[str] = mapped_column(String, primary_key=True)
    is_active: Mapped[bool] = mapped_column(Boolean, nullable=False, default=True)


class IdempotencyLedgerRow(Base):
    __tablename__ = "idempotency_ledger"
    tenant_id: Mapped[str] = mapped_column(String, primary_key=True)
    source_system: Mapped[str] = mapped_column(String, primary_key=True)
    source_invoice_id: Mapped[str] = mapped_column(String, primary_key=True)
    target_system: Mapped[str] = mapped_column(String, primary_key=True)
    semantic_version: Mapped[str] = mapped_column(String, primary_key=True)
    state: Mapped[str] = mapped_column(String, nullable=False)
    idempotency_key: Mapped[str] = mapped_column(String, nullable=False)
```

In the same edit, define these additional ORM classes with exact `__tablename__` values and tenant-scoped keys:

- `IntegrationBindingRow` (`integration_bindings`)
- `SyncCheckpointRow` (`sync_checkpoints`)
- `InvoiceMappingRow` (`invoice_mappings`)
- `SyncRunRow` (`sync_runs`)
- `SyncAttemptRow` (`sync_attempts`)
- `ReconciliationDriftRow` (`reconciliation_drifts`)
- `WorkItemRow` (`work_items`)

Update `pyproject.toml` dependencies with:

```toml
dependencies = [
  "pydantic>=2.0,<3.0",
  "SQLAlchemy>=2.0,<3.0",
  "fastapi>=0.115,<1.0",
  "uvicorn>=0.30,<1.0",
]
```

- [ ] **Step 4: Run test to verify it passes**

Run: `uv run pytest tests/test_storage_schema.py::test_reliability_tables_exist -v`

Expected: PASS

- [ ] **Step 5: Commit**

```bash
git add pyproject.toml invoice_sync/storage.py tests/test_storage_schema.py uv.lock
git commit -m "feat: add production reliability schema"
```

---

### Task 2: Implement idempotency ledger state machine

**Files:**
- Create: `invoice_sync/ledger.py`
- Modify: `invoice_sync/errors.py`
- Create: `tests/test_ledger.py`

- [ ] **Step 1: Write the failing test**

```python
from invoice_sync.ledger import LedgerService


def test_ledger_claim_is_unique_per_semantic_key(db_store):
    ledger = LedgerService(db_store)
    key = ("tenant_a", "source_a", "inv_1", "target_a", "v1")

    first = ledger.claim(*key, idempotency_key="tenant_a:source_a:inv_1:v1")
    second = ledger.claim(*key, idempotency_key="tenant_a:source_a:inv_1:v1")

    assert first.state == "claimed"
    assert second.state in {"claimed", "exported"}
    assert first.ledger_id == second.ledger_id
```

- [ ] **Step 2: Run test to verify it fails**

Run: `uv run pytest tests/test_ledger.py::test_ledger_claim_is_unique_per_semantic_key -v`

Expected: FAIL because `LedgerService` is missing.

- [ ] **Step 3: Write minimal implementation**

```python
class LedgerService:
    """Own idempotency transitions so exactly-once rules stay in one place."""

    def __init__(self, store: SQLiteStateStore):
        self.store = store

    def claim(self, tenant_id: str, source_system: str, source_invoice_id: str, target_system: str, semantic_version: str, idempotency_key: str):
        with Session(self.store.engine) as session:
            row = session.get(IdempotencyLedgerRow, (tenant_id, source_system, source_invoice_id, target_system, semantic_version))
            if row is None:
                row = IdempotencyLedgerRow(
                    tenant_id=tenant_id,
                    source_system=source_system,
                    source_invoice_id=source_invoice_id,
                    target_system=target_system,
                    semantic_version=semantic_version,
                    state="claimed",
                    idempotency_key=idempotency_key,
                )
                session.add(row)
                session.commit()
            return row
```

In the same edit, add these exact methods with explicit state targets:

```python
def mark_exported(self, ledger_row: IdempotencyLedgerRow, target_record_id: str) -> None: ...
def mark_retryable(self, ledger_row: IdempotencyLedgerRow, reason: str) -> None: ...
def mark_permanent_failure(self, ledger_row: IdempotencyLedgerRow, reason: str) -> None: ...
def mark_verification_needed(self, ledger_row: IdempotencyLedgerRow, reason: str) -> None: ...
```

- [ ] **Step 4: Run test to verify it passes**

Run: `uv run pytest tests/test_ledger.py -v`

Expected: PASS

- [ ] **Step 5: Commit**

```bash
git add invoice_sync/ledger.py invoice_sync/errors.py tests/test_ledger.py
git commit -m "feat: add idempotency ledger state machine"
```

---

### Task 3: Add scheduler + worker with resilient retry and checkpoint rules

**Files:**
- Create: `invoice_sync/scheduler.py`
- Create: `invoice_sync/worker.py`
- Modify: `invoice_sync/sync.py`
- Create: `tests/test_scheduler.py`
- Create: `tests/test_worker.py`

- [ ] **Step 1: Write the failing test**

```python
from invoice_sync.scheduler import SchedulerService


def test_scheduler_enqueues_work_per_active_binding(db_store):
    scheduler = SchedulerService(db_store)
    scheduler.plan_once()

    items = scheduler.list_pending_items()
    assert len(items) == 1
    assert items[0].tenant_id == "tenant_a"
```

- [ ] **Step 2: Run test to verify it fails**

Run: `uv run pytest tests/test_scheduler.py::test_scheduler_enqueues_work_per_active_binding -v`

Expected: FAIL because scheduler service is missing.

- [ ] **Step 3: Write minimal implementation**

```python
class SchedulerService:
    """Plan tenant work windows so workers process bounded, isolated batches."""

    def __init__(self, store: SQLiteStateStore):
        self.store = store

    def plan_once(self) -> int:
        enqueued = 0
        with Session(self.store.engine) as session:
            bindings = session.query(IntegrationBindingRow).all()
            for binding in bindings:
                session.add(WorkItemRow(tenant_id=binding.tenant_id, source_system=binding.source_system, target_system=binding.target_system, status="pending"))
                enqueued += 1
            session.commit()
        return enqueued
```

In the same edit, implement this worker entrypoint:

```python
def process_next(self) -> bool:
    item = self._claim_next_item()
    if item is None:
        return False
    self._process_item(item)
    return True
```

Implement `_process_item` with these ordered actions:
1. fetch page from source with stored checkpoint,
2. `ledger.claim(...)` per invoice,
3. export with retry wrapper,
4. ledger transition (`mark_exported` / `mark_retryable` / `mark_permanent_failure` / `mark_verification_needed`),
5. mapping write for exported invoice,
6. checkpoint advance only after page terminalization.

- [ ] **Step 4: Run test to verify it passes**

Run: `uv run pytest tests/test_scheduler.py tests/test_worker.py -v`

Expected: PASS

- [ ] **Step 5: Commit**

```bash
git add invoice_sync/scheduler.py invoice_sync/worker.py invoice_sync/sync.py tests/test_scheduler.py tests/test_worker.py
git commit -m "feat: add scheduler and resilient worker flow"
```

---

### Task 4: Add Ops API trace/replay/reconciliation endpoints

**Files:**
- Create: `invoice_sync/reconcile.py`
- Create: `invoice_sync/ops_api.py`
- Create: `tests/test_reconcile.py`
- Create: `tests/test_ops_api.py`
- Modify: `main.py`

- [ ] **Step 1: Write the failing test**

```python
from fastapi.testclient import TestClient
from invoice_sync.ops_api import create_app


def test_trace_endpoint_returns_invoice_timeline(db_store):
    app = create_app(db_store)
    client = TestClient(app)

    response = client.get("/ops/trace", params={"tenant_id": "tenant_a", "source_system": "source_a", "source_invoice_id": "inv_1", "target_system": "target_a"})

    assert response.status_code == 200
    body = response.json()
    assert body["tenant_id"] == "tenant_a"
    assert "events" in body
```

- [ ] **Step 2: Run test to verify it fails**

Run: `uv run pytest tests/test_ops_api.py::test_trace_endpoint_returns_invoice_timeline -v`

Expected: FAIL because ops API does not exist.

- [ ] **Step 3: Write minimal implementation**

```python
def create_app(store: SQLiteStateStore) -> FastAPI:
    app = FastAPI(title="Invoice Sync Ops API")

    @app.get("/ops/trace")
    def trace(tenant_id: str, source_system: str, source_invoice_id: str, target_system: str):
        events = load_invoice_events(store, tenant_id, source_system, source_invoice_id, target_system)
        return {
            "tenant_id": tenant_id,
            "source_system": source_system,
            "source_invoice_id": source_invoice_id,
            "target_system": target_system,
            "events": events,
        }

    return app
```

In the same edit, add these exact handlers:

```python
@app.post("/ops/replay/invoice")
def replay_invoice(request: ReplayInvoiceRequest): ...

@app.post("/ops/reconcile/window")
def reconcile_window(request: ReconcileWindowRequest): ...
```

Implement `invoice_sync/reconcile.py` with:

```python
def classify_drift(source_invoice_id: str, has_mapping: bool, target_state: str | None) -> str: ...
def reconcile_window(store: SQLiteStateStore, tenant_id: str, source_system: str, target_system: str, start_cursor: str, end_cursor: str) -> list[dict]: ...
```

- [ ] **Step 4: Run test to verify it passes**

Run: `uv run pytest tests/test_reconcile.py tests/test_ops_api.py -v`

Expected: PASS

- [ ] **Step 5: Commit**

```bash
git add invoice_sync/reconcile.py invoice_sync/ops_api.py tests/test_reconcile.py tests/test_ops_api.py main.py
git commit -m "feat: add ops api and reconciliation flow"
```

---

### Task 5: Add telemetry and production docs

**Files:**
- Create: `invoice_sync/telemetry.py`
- Modify: `invoice_sync/worker.py`
- Modify: `README.md`
- Modify: `docs/decision-record.md`

- [ ] **Step 1: Write the failing test**

```python
from invoice_sync.telemetry import MetricsSink


def test_worker_emits_retry_and_success_metrics(metrics_sink, worker_service):
    worker_service.process_next()
    assert metrics_sink.counter("sync_export_success_total") >= 1
```

- [ ] **Step 2: Run test to verify it fails**

Run: `uv run pytest tests/test_worker.py::test_worker_emits_retry_and_success_metrics -v`

Expected: FAIL because telemetry hooks are missing.

- [ ] **Step 3: Write minimal implementation**

```python
class MetricsSink:
    """Record operational counters so reliability behavior is visible in production."""

    def __init__(self):
        self._counters: dict[str, int] = {}

    def incr(self, name: str, value: int = 1) -> None:
        self._counters[name] = self._counters.get(name, 0) + value

    def counter(self, name: str) -> int:
        return self._counters.get(name, 0)
```

In the same edit, wire metrics and logs through this worker helper:

```python
def _emit_transition(self, tenant_id: str, source_invoice_id: str, transition: str) -> None:
    self.metrics.incr(f"sync_transition_{transition}_total")
    self.logger.info(
        "sync_transition",
        extra={"tenant_id": tenant_id, "source_invoice_id": source_invoice_id, "transition": transition},
    )
```

Update docs with exact sections:
- `README.md`: `Production-like run`, `Ops API usage`, `Environment variables`
- `docs/decision-record.md`: `Operational limitations`, `Alerting and SLO notes`

- [ ] **Step 4: Run test to verify it passes**

Run: `uv run pytest tests/test_worker.py -v`

Expected: PASS

- [ ] **Step 5: Commit**

```bash
git add invoice_sync/telemetry.py invoice_sync/worker.py README.md docs/decision-record.md tests/test_worker.py
git commit -m "feat: add telemetry and production runbook docs"
```

---

### Task 6: Final production reliability verification

**Files:**
- Modify: `tests/test_worker.py`
- Modify: `tests/test_ops_api.py`

- [ ] **Step 1: Write the failing concurrency test**

```python
def test_concurrent_workers_do_not_double_export_same_invoice(worker_a, worker_b):
    worker_a.process_next()
    worker_b.process_next()
    assert exported_target_records("tenant_a", "inv_1") == 1
```

- [ ] **Step 2: Run test to verify it fails**

Run: `uv run pytest tests/test_worker.py::test_concurrent_workers_do_not_double_export_same_invoice -v`

Expected: FAIL until row-level claim/lease logic is atomic.

- [ ] **Step 3: Implement atomic claim/lease**

```python
def claim_next_work_item(session: Session) -> WorkItemRow | None:
    row = session.execute(
        select(WorkItemRow).where(WorkItemRow.status == "pending").order_by(WorkItemRow.created_at).with_for_update(skip_locked=True)
    ).scalars().first()
    if row is None:
        return None
    row.status = "in_progress"
    return row
```

Add SQLite fallback for local tests using single-writer transaction semantics.

- [ ] **Step 4: Run full suite**

Run: `uv run pytest -q`

Expected: PASS

- [ ] **Step 5: Commit**

```bash
git add invoice_sync/worker.py tests/test_worker.py tests/test_ops_api.py
git commit -m "feat: harden worker concurrency and final verification"
```

---

## Final verification commands

```bash
uv sync --extra test
uv run pytest -q
uv run python main.py
```

Confirm:

- exactly-once behavior under replay and worker race,
- retry/permanent/ambiguous transitions are explicit and test-covered,
- tenant isolation keys are enforced in scheduler/worker/API paths,
- trace/replay/reconciliation endpoints operate on persisted run state,
- docs describe production-like operation and current limits.
