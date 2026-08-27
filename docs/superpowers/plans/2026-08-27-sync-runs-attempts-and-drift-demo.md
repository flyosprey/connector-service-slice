# Sync Runs/Attempts Instrumentation and Drift Demo Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Wire real writes into the previously-dead `sync_runs`/`sync_attempts` tables during normal scheduling/processing, and extend `demo_lifecycle.py` with a third invoice that produces a genuine `reconciliation_drifts` row.

**Architecture:** `SchedulerService.plan_once()` creates a `sync_runs` row (`run_id = work_item_id`) alongside each `WorkItemRow` it enqueues. `WorkerService` updates that run's status as it claims/completes work, and writes one `sync_attempts` row per invoice-level ledger transition (reusing the same data already computed for `_emit_transition`). `demo_lifecycle.py` adds `inv_3` (always permanently rejected by the demo target) and a second scheduler/worker cycle to process it, then reports real run/attempt/drift data pulled from the DB instead of hardcoded text.

**Tech Stack:** Python, SQLAlchemy ORM (SQLite), pytest.

---

### Task 1: Add `SyncRunRow`/`SyncAttemptRow` helper methods to `SQLiteStateStore`

**Files:**
- Modify: `invoice_sync/repositories/sync_state.py`
- Test: `tests/test_storage.py`

- [ ] **Step 1: Write the failing tests**

Add to the end of `tests/test_storage.py`:

```python
from sqlalchemy.orm import Session

from invoice_sync.repositories.sync_state import SQLiteStateStore, SyncAttemptRow, SyncRunRow


def test_create_run_and_update_run_status(tmp_path):
    """Prove sync run rows can be created and their status updated so runs are auditable end to end."""
    store = SQLiteStateStore(tmp_path / "sync.db")
    store.initialize()

    store.create_run("tenant_a", "source_a", "target_a", "run_1")
    with Session(store.engine) as session:
        run = session.get(SyncRunRow, ("tenant_a", "source_a", "target_a", "run_1"))
    assert run is not None
    assert run.status == "pending"

    store.update_run_status("tenant_a", "source_a", "target_a", "run_1", "completed")
    with Session(store.engine) as session:
        run = session.get(SyncRunRow, ("tenant_a", "source_a", "target_a", "run_1"))
    assert run.status == "completed"


def test_update_run_status_is_a_noop_for_unknown_run(tmp_path):
    """Prove updating a missing run does not raise so callers can update defensively."""
    store = SQLiteStateStore(tmp_path / "sync.db")
    store.initialize()

    store.update_run_status("tenant_a", "source_a", "target_a", "missing_run", "completed")


def test_record_attempt_writes_row_linked_to_run(tmp_path):
    """Prove attempt rows persist per run so per-invoice outcomes are auditable."""
    store = SQLiteStateStore(tmp_path / "sync.db")
    store.initialize()
    store.create_run("tenant_a", "source_a", "target_a", "run_1")

    attempt_id = store.record_attempt("tenant_a", "source_a", "target_a", "run_1", "claimed")

    with Session(store.engine) as session:
        attempt = session.get(
            SyncAttemptRow,
            ("tenant_a", "source_a", "target_a", "run_1", attempt_id),
        )
    assert attempt is not None
    assert attempt.status == "claimed"
```

- [ ] **Step 2: Run tests to verify they fail**

Run: `python -m pytest tests/test_storage.py -v`
Expected: FAIL with `AttributeError: 'SQLiteStateStore' object has no attribute 'create_run'` (and similarly for `update_run_status`/`record_attempt`), and `ImportError`/`AttributeError` for `SyncRunRow`/`SyncAttemptRow` if not yet exported — both are already defined in `sync_state.py`, so only the new methods should be missing.

- [ ] **Step 3: Add `uuid4` import**

In `invoice_sync/repositories/sync_state.py`, add to the top imports:

```python
from pathlib import Path
from uuid import uuid4
```

(keep the existing `from pathlib import Path` line; just add the `uuid4` import beneath it)

- [ ] **Step 4: Implement the three new methods**

In `invoice_sync/repositories/sync_state.py`, add these methods at the end of `SQLiteStateStore` (after `get_mapping`):

```python
    def create_run(
        self,
        tenant_id: str,
        source_system: str,
        target_system: str,
        run_id: str,
        status: str = "pending",
        session: Session | None = None,
    ) -> None:
        """Insert a sync run row so scheduling and worker progress share one observability record."""
        if session is None:
            with Session(self.engine) as own_session:
                self.create_run(
                    tenant_id,
                    source_system,
                    target_system,
                    run_id,
                    status=status,
                    session=own_session,
                )
                own_session.commit()
            return

        session.add(
            SyncRunRow(
                tenant_id=tenant_id,
                source_system=source_system,
                target_system=target_system,
                run_id=run_id,
                status=status,
            )
        )

    def update_run_status(
        self,
        tenant_id: str,
        source_system: str,
        target_system: str,
        run_id: str,
        status: str,
        session: Session | None = None,
    ) -> None:
        """Update a run's status so operators can see scheduling/worker progress without re-deriving it."""
        if session is None:
            with Session(self.engine) as own_session:
                self.update_run_status(
                    tenant_id,
                    source_system,
                    target_system,
                    run_id,
                    status,
                    session=own_session,
                )
                own_session.commit()
            return

        row = session.get(SyncRunRow, (tenant_id, source_system, target_system, run_id))
        if row is not None:
            row.status = status

    def record_attempt(
        self,
        tenant_id: str,
        source_system: str,
        target_system: str,
        run_id: str,
        status: str,
        session: Session | None = None,
    ) -> str:
        """Insert one attempt row per invoice-level outcome so retries and failures stay auditable per run."""
        attempt_id = uuid4().hex
        if session is None:
            with Session(self.engine) as own_session:
                own_session.add(
                    SyncAttemptRow(
                        tenant_id=tenant_id,
                        source_system=source_system,
                        target_system=target_system,
                        run_id=run_id,
                        attempt_id=attempt_id,
                        status=status,
                    )
                )
                own_session.commit()
            return attempt_id

        session.add(
            SyncAttemptRow(
                tenant_id=tenant_id,
                source_system=source_system,
                target_system=target_system,
                run_id=run_id,
                attempt_id=attempt_id,
                status=status,
            )
        )
        return attempt_id
```

- [ ] **Step 5: Run tests to verify they pass**

Run: `python -m pytest tests/test_storage.py -v`
Expected: PASS (all tests in the file, including the 3 new ones)

- [ ] **Step 6: Commit**

```bash
git add invoice_sync/repositories/sync_state.py tests/test_storage.py
git commit -m "feat: add sync_runs/sync_attempts store helper methods"
```

---

### Task 2: Wire `SchedulerService.plan_once()` to create a run per enqueued work item

**Files:**
- Modify: `invoice_sync/services/scheduler.py`
- Test: `tests/test_scheduler.py`

- [ ] **Step 1: Write the failing test**

Add to `tests/test_scheduler.py` (add these imports alongside the existing ones at the top):

```python
from invoice_sync.repositories.sync_state import (
    IntegrationBindingRow,
    SQLiteStateStore,
    SyncRunRow,
    TenantRow,
    WorkItemRow,
)
```

Add this test function:

```python
def test_scheduler_creates_a_sync_run_row_per_enqueued_work_item(tmp_path):
    """Prove plan_once() creates a matching sync_runs row so runs are observable from creation."""
    store = _store(tmp_path)
    with Session(store.engine) as session:
        session.add(TenantRow(id="tenant_a", is_active=True))
        session.add(
            IntegrationBindingRow(
                tenant_id="tenant_a",
                source_system="source_a",
                target_system="target_a",
                is_active=True,
                config=None,
            )
        )
        session.commit()

    scheduler = SchedulerService(store)
    scheduler.plan_once()
    items = scheduler.list_pending_items()

    assert len(items) == 1
    with Session(store.engine) as session:
        run = session.get(
            SyncRunRow,
            ("tenant_a", "source_a", "target_a", items[0].work_item_id),
        )
    assert run is not None
    assert run.status == "pending"
```

- [ ] **Step 2: Run test to verify it fails**

Run: `python -m pytest tests/test_scheduler.py::test_scheduler_creates_a_sync_run_row_per_enqueued_work_item -v`
Expected: FAIL with `assert run is not None` failing (no `sync_runs` row was created)

- [ ] **Step 3: Wire `create_run` into `plan_once`**

In `invoice_sync/services/scheduler.py`, update the work-item insertion block inside `plan_once`:

```python
                try:
                    with session.begin_nested():
                        work_item_id = uuid4().hex
                        session.add(
                            WorkItemRow(
                                tenant_id=binding.tenant_id,
                                source_system=binding.source_system,
                                target_system=binding.target_system,
                                work_item_id=work_item_id,
                                status="pending",
                            )
                        )
                        self.store.create_run(
                            binding.tenant_id,
                            binding.source_system,
                            binding.target_system,
                            work_item_id,
                            status="pending",
                            session=session,
                        )
                        session.flush()
                except IntegrityError as error:
```

This replaces the previous block that inlined `work_item_id=uuid4().hex` directly in the `WorkItemRow(...)` call — pull it out to a local variable so the same id is reused for `create_run`.

- [ ] **Step 4: Run test to verify it passes**

Run: `python -m pytest tests/test_scheduler.py -v`
Expected: PASS (all tests in the file)

- [ ] **Step 5: Commit**

```bash
git add invoice_sync/services/scheduler.py tests/test_scheduler.py
git commit -m "feat: create a sync_runs row for every scheduled work item"
```

---

### Task 3: Wire `WorkerService` to update run status and record attempts

**Files:**
- Modify: `invoice_sync/services/worker.py`
- Test: `tests/test_worker.py`

- [ ] **Step 1: Write the failing tests**

Add these imports to the top of `tests/test_worker.py` (alongside the existing `from invoice_sync.repositories.sync_state import (...)` block — add `SyncAttemptRow` and `SyncRunRow` to that import list):

```python
from invoice_sync.repositories.sync_state import (
    IdempotencyLedgerRow,
    IntegrationBindingRow,
    SQLiteStateStore,
    SyncAttemptRow,
    SyncRunRow,
    TenantRow,
    WorkItemRow,
)
```

Add `PermanentSyncError` to the existing `from invoice_sync.errors import (...)` import line at the top of `tests/test_worker.py`:

```python
from invoice_sync.errors import PermanentSyncError, RateLimitSyncError, RetryableSyncError, VerificationNeededSyncError
```

Add this test double near the other test doubles (after `_ScenarioTarget`) — note `_ScenarioTarget`'s `"permanent_failure"` outcome actually raises a plain `RuntimeError` (see its source), so a dedicated double is needed here to raise the real `PermanentSyncError` the worker's `except PermanentSyncError` branch expects:

```python
class _PermanentFailureTarget:
    """Always raise a permanent failure so worker tests can verify non-retryable outcomes deterministically."""

    def export_invoice(self, invoice, idempotency_key):
        raise PermanentSyncError("simulated permanent rejection")
```

Add these test functions to `tests/test_worker.py`:

```python
def test_worker_marks_run_completed_and_records_claimed_and_exported_attempts(tmp_path):
    """Prove a fully successful page marks its run completed and logs one claimed+exported attempt per invoice."""
    store = _store(tmp_path)
    _seed_binding_and_item(store, work_item_id="w1")
    store.create_run("tenant_a", "source_a", "target_a", "w1")
    source = _StaticSource(
        {
            None: InvoiceBatch(
                invoices=[_invoice("tenant_a", "inv_1"), _invoice("tenant_a", "inv_2")],
                next_cursor="2",
                has_more=False,
            )
        }
    )
    target = _RecordingTarget()
    worker = WorkerService(
        store,
        sources={"source_a": source},
        targets={"target_a": target},
    )

    worker.process_next()

    with Session(store.engine) as session:
        run = session.get(SyncRunRow, ("tenant_a", "source_a", "target_a", "w1"))
        attempt_statuses = session.execute(
            select(SyncAttemptRow.status).where(
                SyncAttemptRow.tenant_id == "tenant_a",
                SyncAttemptRow.source_system == "source_a",
                SyncAttemptRow.target_system == "target_a",
                SyncAttemptRow.run_id == "w1",
            )
        ).scalars().all()

    assert run is not None
    assert run.status == "completed"
    assert sorted(attempt_statuses) == ["claimed", "claimed", "exported", "exported"]


def test_worker_records_final_failed_attempt_for_permanent_failure(tmp_path):
    """Prove a permanently-failing export logs a claimed+final_failed attempt pair and still completes the run."""
    store = _store(tmp_path)
    _seed_binding_and_item(store, work_item_id="w1")
    store.create_run("tenant_a", "source_a", "target_a", "w1")
    source = _StaticSource(
        {
            None: InvoiceBatch(
                invoices=[_invoice("tenant_a", "inv_1")],
                next_cursor="1",
                has_more=False,
            )
        }
    )
    target = _PermanentFailureTarget()
    worker = WorkerService(
        store,
        sources={"source_a": source},
        targets={"target_a": target},
    )

    worker.process_next()

    with Session(store.engine) as session:
        run = session.get(SyncRunRow, ("tenant_a", "source_a", "target_a", "w1"))
        attempt_statuses = session.execute(
            select(SyncAttemptRow.status).where(
                SyncAttemptRow.tenant_id == "tenant_a",
                SyncAttemptRow.source_system == "source_a",
                SyncAttemptRow.target_system == "target_a",
                SyncAttemptRow.run_id == "w1",
            )
        ).scalars().all()

    assert run is not None
    assert run.status == "completed"
    assert sorted(attempt_statuses) == ["claimed", "final_failed"]


def test_worker_leaves_run_in_progress_when_page_is_not_terminalized(tmp_path):
    """Prove a run stays in_progress (not completed) while retryable work is still pending reclaim."""
    store = _store(tmp_path)
    _seed_binding_and_item(store, work_item_id="w1")
    store.create_run("tenant_a", "source_a", "target_a", "w1")
    source = _StaticSource(
        {
            None: InvoiceBatch(
                invoices=[_invoice("tenant_a", "inv_1")],
                next_cursor="1",
                has_more=False,
            )
        }
    )
    target = _RecordingTarget(fail_times=10)
    worker = WorkerService(
        store,
        sources={"source_a": source},
        targets={"target_a": target},
        max_attempts=1,
        sleep_fn=lambda _delay: None,
    )

    worker.process_next()

    with Session(store.engine) as session:
        run = session.get(SyncRunRow, ("tenant_a", "source_a", "target_a", "w1"))

    assert run is not None
    assert run.status == "in_progress"
```

- [ ] **Step 2: Run tests to verify they fail**

Run: `python -m pytest tests/test_worker.py -k "run_completed or final_failed_attempt or not_terminalized" -v`
Expected: FAIL — `run` will be `None` in all three (no `sync_runs` rows are updated yet) or attempt lists will be empty.

- [ ] **Step 3: Instrument `WorkerService`**

In `invoice_sync/services/worker.py`, update `_process_item` — add a run-status update right after claiming, capture `run_id`, and thread it through:

```python
    def _process_item(self, work_item: WorkItemRow) -> None:
        """Process exactly one source page and checkpoint only when every invoice reached a terminal outcome."""
        source = self.sources[work_item.source_system]
        target = self.targets[work_item.target_system]
        run_id = work_item.work_item_id

        self.store.update_run_status(
            work_item.tenant_id,
            work_item.source_system,
            work_item.target_system,
            run_id,
            "in_progress",
        )

        cursor = self.store.get_checkpoint(work_item.tenant_id, work_item.source_system, work_item.target_system)
        page = source.fetch_invoices(cursor)

        terminalized = True
        for invoice in page.invoices:
            if invoice.tenant_id != work_item.tenant_id:
                entry = self.ledger.claim(
                    work_item.tenant_id,
                    work_item.source_system,
                    invoice.source_id,
                    work_item.target_system,
                    self.semantic_version,
                    idempotency_key=self._idempotency_key(work_item.tenant_id, work_item.source_system, invoice.source_id),
                )
                if entry.state == "claimed":
                    self._emit_transition(entry, transition="claimed", run_id=run_id)
                reason = "tenant scope mismatch between work item and source invoice"
                self.ledger.mark_permanent_failure(
                    entry,
                    reason=reason,
                )
                self._emit_transition(entry, transition="final_failed", reason=reason, run_id=run_id)
                continue

            if invoice.source_system != work_item.source_system:
                entry = self.ledger.claim(
                    work_item.tenant_id,
                    work_item.source_system,
                    invoice.source_id,
                    work_item.target_system,
                    self.semantic_version,
                    idempotency_key=self._idempotency_key(work_item.tenant_id, work_item.source_system, invoice.source_id),
                )
                if entry.state == "claimed":
                    self._emit_transition(entry, transition="claimed", run_id=run_id)
                reason = "source scope mismatch between work item and source invoice"
                self.ledger.mark_permanent_failure(
                    entry,
                    reason=reason,
                )
                self._emit_transition(entry, transition="final_failed", reason=reason, run_id=run_id)
                continue

            idempotency_key = self._idempotency_key(work_item.tenant_id, work_item.source_system, invoice.source_id)
            entry = self.ledger.claim(
                work_item.tenant_id,
                work_item.source_system,
                invoice.source_id,
                work_item.target_system,
                self.semantic_version,
                idempotency_key=idempotency_key,
            )
            if entry.state == "claimed":
                self._emit_transition(entry, transition="claimed", run_id=run_id)
            is_terminal = self._process_invoice(
                entry=entry,
                invoice=invoice,
                target=target,
                idempotency_key=idempotency_key,
                run_id=run_id,
            )
            terminalized = terminalized and is_terminal

        with Session(self.store.engine) as session:
            row = session.get(
                WorkItemRow,
                (work_item.tenant_id, work_item.source_system, work_item.target_system, work_item.work_item_id),
            )
            if row is None:
                return
            if terminalized:
                self.store.save_checkpoint(
                    work_item.tenant_id,
                    work_item.source_system,
                    work_item.target_system,
                    page.next_cursor,
                    session=session,
                )
                row.status = "completed"
                self.store.update_run_status(
                    work_item.tenant_id,
                    work_item.source_system,
                    work_item.target_system,
                    run_id,
                    "completed",
                    session=session,
                )
            else:
                row.status = "pending"
            session.commit()
```

Now update `_process_invoice` to accept and forward `run_id`:

```python
    def _process_invoice(
        self,
        *,
        entry: LedgerEntry,
        invoice,
        target: TargetConnector,
        idempotency_key: str,
        run_id: str,
    ) -> bool:
        """Apply ledger transitions around export attempts so replay and retries remain deterministic."""
        if entry.state in {"exported", "permanent_failure"}:
            return True

        for attempt in range(1, self.max_attempts + 1):
            try:
                exported = target.export_invoice(invoice, idempotency_key)
                with Session(self.store.engine) as session:
                    self.ledger.mark_exported(
                        entry,
                        target_record_id=exported.target_id,
                        session=session,
                    )
                    self.store.record_mapping(
                        tenant_id=entry.tenant_id,
                        source_system=entry.source_system,
                        source_id=entry.source_invoice_id,
                        target_system=entry.target_system,
                        target_id=exported.target_id,
                        idempotency_key=exported.idempotency_key,
                        session=session,
                    )
                    session.commit()
                self._emit_transition(entry, transition="exported", run_id=run_id)
                return True
            except RetryableSyncError as error:
                if attempt >= self.max_attempts:
                    self.ledger.mark_retryable(entry, reason=str(error))
                    self._emit_transition(entry, transition="retryable", reason=str(error), attempt=attempt, run_id=run_id)
                    return False
                delay = retry_delay_for_error(
                    error,
                    attempt_index=attempt,
                    base_delay_seconds=self.base_backoff_seconds,
                    jitter_ratio=self.jitter_ratio,
                    random_value=self.random_fn(),
                )
                self.sleep_fn(delay)
            except PermanentSyncError as error:
                self.ledger.mark_permanent_failure(entry, reason=str(error))
                self._emit_transition(entry, transition="final_failed", reason=str(error), attempt=attempt, run_id=run_id)
                return True
            except VerificationNeededSyncError as error:
                self.ledger.mark_verification_needed(entry, reason=str(error))
                self._emit_transition(entry, transition="verification_needed", reason=str(error), attempt=attempt, run_id=run_id)
                return False

        self.ledger.mark_retryable(entry, reason="retry attempts exhausted")
        self._emit_transition(entry, transition="retryable", reason="retry attempts exhausted", attempt=self.max_attempts, run_id=run_id)
        return False
```

Finally, update `_emit_transition` to accept `run_id` and record the attempt:

```python
    def _emit_transition(
        self,
        entry: LedgerEntry,
        transition: str,
        *,
        reason: str | None = None,
        attempt: int | None = None,
        run_id: str,
    ) -> None:
        """Emit transition metrics/logs and persist a sync_attempts row so reliability behavior is externally observable."""
        self.metrics.incr(f"sync_transition_{transition}_total")
        extra = {
            "tenant_id": entry.tenant_id,
            "source_system": entry.source_system,
            "source_invoice_id": entry.source_invoice_id,
            "target_system": entry.target_system,
            "semantic_version": entry.semantic_version,
            "transition": transition,
        }
        if reason is not None:
            extra["reason"] = reason
        if attempt is not None:
            extra["attempt"] = attempt
        self.logger.info(
            "sync_transition",
            extra=extra,
        )
        self.store.record_attempt(
            entry.tenant_id,
            entry.source_system,
            entry.target_system,
            run_id,
            transition,
        )
```

- [ ] **Step 4: Run tests to verify they pass**

Run: `python -m pytest tests/test_worker.py -v`
Expected: PASS (all tests in the file — the 3 new ones plus every pre-existing worker test, since `run_id` is now a required keyword arg supplied at every call site)

- [ ] **Step 5: Commit**

```bash
git add invoice_sync/services/worker.py tests/test_worker.py
git commit -m "feat: record sync run status and per-invoice sync attempts in WorkerService"
```

---

### Task 4: Add `inv_3` fixture and permanent-failure rule in the demo target

**Files:**
- Modify: `fixtures/demo_invoices.json`
- Modify: `demo_lifecycle.py`

- [ ] **Step 1: Add `inv_3` to the fixture**

In `fixtures/demo_invoices.json`, add a third entry to the JSON array (after `inv_2`):

```json
    {
        "tenant_id": "tenant_a",
        "source_system": "source_a",
        "source_id": "inv_3",
        "number": "INV-3",
        "customer_ref": "cust_3",
        "currency": "EUR",
        "status": "open",
        "total_amount": "45"
    }
```

- [ ] **Step 2: Add the permanent-failure rule to `RetryOnceTarget`**

In `demo_lifecycle.py`, update the `RetryOnceTarget` class and its import line:

```python
from invoice_sync.errors import PermanentSyncError, RetryableSyncError
```

```python
class RetryOnceTarget(FakeTargetConnector):
    """Fail the first export so the demo visibly exercises retry recovery, and always reject inv_3."""

    def __init__(self) -> None:
        super().__init__()
        self.attempts = 0

    def export_invoice(self, invoice: Invoice, idempotency_key: str):
        self.attempts += 1
        if invoice.source_id == "inv_3":
            raise PermanentSyncError("simulated permanently invalid invoice")
        if self.attempts == 1:
            raise RetryableSyncError("simulated temporary target outage")
        return super().export_invoice(invoice, idempotency_key)
```

- [ ] **Step 3: Run the existing demo scripts manually to sanity-check no crash**

Run: `rm -f /tmp/sync-demo-check.db && SYNC_DB_PATH=/tmp/sync-demo-check.db python main.py`
Expected: `exported=3 skipped=0` (main.py's plain `FakeTargetConnector` exports all 3 successfully, since it has no special rule for `inv_3`)

Run: `rm -f /tmp/lifecycle-demo-check.db && SYNC_DB_PATH=/tmp/lifecycle-demo-check.db python demo_lifecycle.py`
Expected: runs without crashing (output text is still the old format at this point — that's fixed in Task 5). Clean up: `rm -f /tmp/sync-demo-check.db /tmp/lifecycle-demo-check.db`

- [ ] **Step 4: Commit**

```bash
git add fixtures/demo_invoices.json demo_lifecycle.py
git commit -m "feat: add inv_3 fixture and permanent-failure rule in demo target"
```

---

### Task 5: Update `demo_lifecycle.py` output to report real runs/attempts/drifts

**Files:**
- Modify: `demo_lifecycle.py`

- [ ] **Step 1: Add imports and a `_run_summary` helper**

At the top of `demo_lifecycle.py`, update imports:

```python
import os
from collections import Counter
from pathlib import Path

from sqlalchemy import select
from sqlalchemy.orm import Session

from invoice_sync import FakeTargetConnector, FixtureSourceConnector, Invoice, load_fixture_invoices
from invoice_sync.errors import PermanentSyncError, RetryableSyncError
from invoice_sync.repositories.sync_state import (
    IdempotencyLedgerRow,
    IntegrationBindingRow,
    SQLiteStateStore,
    SyncAttemptRow,
    SyncRunRow,
    TenantRow,
)
from invoice_sync.services.ops_api import load_invoice_events
from invoice_sync.services.reconcile import reconcile_window
from invoice_sync.services.scheduler import SchedulerService
from invoice_sync.services.worker import WorkerService
```

(This adds `Counter`, `select`, `Session`, `IdempotencyLedgerRow`, `SyncAttemptRow`, `SyncRunRow` to the existing import set, and drops the now-unused `from decimal import Decimal` line — `Decimal` was only used by the old `_demo_invoices()` function, which no longer exists in this file.)

Add this helper function after `_seed_tenant`:

```python
def _run_summary(store: SQLiteStateStore, run_id: str) -> str:
    """Describe one sync run's status and attempt outcome counts so output reflects real instrumentation."""
    with Session(store.engine) as session:
        run = session.get(SyncRunRow, ("tenant_a", "source_a", "target_a", run_id))
        attempt_statuses = session.execute(
            select(SyncAttemptRow.status).where(
                SyncAttemptRow.tenant_id == "tenant_a",
                SyncAttemptRow.source_system == "source_a",
                SyncAttemptRow.target_system == "target_a",
                SyncAttemptRow.run_id == run_id,
            )
        ).scalars().all()
    status = run.status if run is not None else "unknown"
    counts = dict(Counter(attempt_statuses))
    return f"sync_runs=1 (status={status}); sync_attempts={len(attempt_statuses)} {counts}"


def _ledger_state(store: SQLiteStateStore, source_invoice_id: str) -> str:
    """Read one invoice's ledger state so the demo can report inv_3's permanent-failure outcome."""
    with Session(store.engine) as session:
        row = session.get(
            IdempotencyLedgerRow,
            ("tenant_a", "source_a", source_invoice_id, "target_a", "v1"),
        )
    return row.state if row is not None else "unknown"
```

- [ ] **Step 2: Rewrite `run_demo()` to capture run ids and add the new steps**

Replace the body of `run_demo` (from `scheduled = scheduler.plan_once()` through the final `return "\n".join(output)`) with:

```python
    scheduled = scheduler.plan_once()
    run_id_1 = scheduler.list_pending_items()[0].work_item_id
    output.append(f"1. schedule: enqueued {scheduled} work item")

    worker.process_next()
    checkpoint = store.get_checkpoint("tenant_a", "source_a", "target_a")
    output.append(
        "2. worker processing: exported 2 invoices; "
        f"retryable failure recovered after {target.attempts} target attempts; "
        f"checkpoint={checkpoint}; {_run_summary(store, run_id_1)}"
    )

    store.save_checkpoint("tenant_a", "source_a", "target_a", None)
    replay_scheduled = scheduler.plan_once()
    run_id_2 = scheduler.list_pending_items()[0].work_item_id
    worker.process_next()
    output.append(
        "3. replay: "
        f"enqueued {replay_scheduled} work item; target exports unchanged at "
        f"{len(target._exports)} (idempotent); {_run_summary(store, run_id_2)}"
    )

    page2_scheduled = scheduler.plan_once()
    run_id_3 = scheduler.list_pending_items()[0].work_item_id
    worker.process_next()
    output.append(
        "4. second page: "
        f"enqueued {page2_scheduled} work item; inv_3 ledger_state={_ledger_state(store, 'inv_3')}; "
        f"{_run_summary(store, run_id_3)}"
    )

    events = load_invoice_events(
        store,
        tenant_id="tenant_a",
        source_system="source_a",
        source_invoice_id="inv_1",
        target_system="target_a",
    )
    states = [event["state"] for event in events if event["event_type"] == "ledger"]
    output.append(f"5. trace: inv_1 events={len(events)}; ledger_states={states}")

    drifts = reconcile_window(
        store,
        tenant_id="tenant_a",
        source_system="source_a",
        target_system="target_a",
        start_cursor="inv_1",
        end_cursor="inv_3",
    )
    output.append(
        "6. reconciliation: "
        + ("in_sync" if not drifts else f"drifts={drifts}")
    )

    return "\n".join(output)
```

- [ ] **Step 3: Run the demo manually to inspect output**

Run: `rm -f /tmp/lifecycle-demo-check.db && SYNC_DB_PATH=/tmp/lifecycle-demo-check.db python demo_lifecycle.py`
Expected output shape (exact counts may vary slightly in wording but must include):
```
Invoice lifecycle demonstration
1. schedule: enqueued 1 work item
2. worker processing: exported 2 invoices; retryable failure recovered after 3 target attempts; checkpoint=2; sync_runs=1 (status=completed); sync_attempts=4 {'claimed': 2, 'exported': 2}
3. replay: enqueued 1 work item; target exports unchanged at 2 (idempotent); sync_runs=1 (status=completed); sync_attempts=0 {}
4. second page: enqueued 1 work item; inv_3 ledger_state=permanent_failure; sync_runs=1 (status=completed); sync_attempts=2 {'claimed': 1, 'final_failed': 1}
5. trace: inv_1 events=2; ledger_states=['exported']
6. reconciliation: drifts=[{'tenant_id': 'tenant_a', 'source_system': 'source_a', 'source_invoice_id': 'inv_3', 'target_system': 'target_a', 'drift_type': 'missing_in_target'}]
```
Clean up: `rm -f /tmp/lifecycle-demo-check.db`

- [ ] **Step 4: Commit**

```bash
git add demo_lifecycle.py
git commit -m "feat: report real sync run/attempt/drift data in demo_lifecycle output"
```

---

### Task 6: Update `tests/test_demo_lifecycle.py` assertions

**Files:**
- Modify: `tests/test_demo_lifecycle.py`

- [ ] **Step 1: Replace the test body with assertions matching the new output**

Replace the full contents of `tests/test_demo_lifecycle.py`:

```python
from pathlib import Path

from demo_lifecycle import run_demo


def test_demo_lifecycle_shows_all_review_phases(tmp_path: Path):
    output = run_demo(tmp_path / "demo.db")

    assert "1. schedule" in output
    assert "2. worker processing" in output
    assert "retryable failure recovered" in output
    assert "sync_runs=1 (status=completed)" in output
    assert "3. replay" in output
    assert "target exports unchanged" in output
    assert "4. second page" in output
    assert "inv_3 ledger_state=permanent_failure" in output
    assert "5. trace" in output
    assert "6. reconciliation" in output
    assert "drift_type': 'missing_in_target'" in output
    assert "inv_3" in output
```

- [ ] **Step 2: Run the test to verify it passes**

Run: `python -m pytest tests/test_demo_lifecycle.py -v`
Expected: PASS

- [ ] **Step 3: Commit**

```bash
git add tests/test_demo_lifecycle.py
git commit -m "test: update demo_lifecycle assertions for run/attempt/drift reporting"
```

---

### Task 7: Full-suite verification

**Files:** none (verification only)

- [ ] **Step 1: Run the entire test suite**

Run: `python -m pytest -q`
Expected: all tests pass (no regressions in `test_storage_schema.py`, `test_main.py`, `test_reconcile.py`, etc.)

- [ ] **Step 2: Manually run both demo entrypoints once more end to end**

Run:
```bash
rm -f sync.db demo-lifecycle.db
python main.py
python demo_lifecycle.py
rm -f sync.db demo-lifecycle.db
```
Expected: `main.py` prints `exported=3 skipped=0`; `demo_lifecycle.py` prints the 6-step output from Task 5, Step 3, with a real `missing_in_target` drift for `inv_3`.

- [ ] **Step 3: Final commit if any cleanup was needed**

```bash
git status --short
```
If clean, no further commit is needed — all changes were committed per-task above.
