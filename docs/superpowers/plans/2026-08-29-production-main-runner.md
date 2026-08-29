# Production Main Runner Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Route the current `main.py` fixture sync through the durable scheduler
and worker pipeline so it records the complete operational state.

**Architecture:** `main.py` retains its fixture tenant/source/target setup but
becomes the composition root for `SchedulerService` and `WorkerService`.
`WorkerService` schedules one successor work item and run after a successfully
terminalized page when the source has more pages, allowing the main process to
drain the whole source without using `sync_tenant()`.

**Tech Stack:** Python 3.10+, Pydantic, SQLAlchemy, SQLite, pytest, uv.

---

## File structure

- `invoice_sync/services/worker.py`: add transactional successor work/run
  creation after a terminalized paginated page.
- `main.py`: bootstrap the existing fixture binding and invoke scheduler/worker
  instead of direct `sync_tenant()`.
- `tests/test_worker.py`: prove successor scheduling occurs only for terminal
  pages with a next cursor.
- `tests/test_main.py`: prove the CLI produces full durable production state.
- `README.md`: describe `main.py` as the scheduler/worker local runner.
- `DELIVERY.md`: update the runnable entry point description.

### Task 1: Schedule the next source page from the worker

**Files:**
- Modify: `tests/test_worker.py`
- Modify: `invoice_sync/services/worker.py`

- [ ] **Step 1: Write the failing successor-work test**

Append a test using the existing worker fixture helpers. Seed an active
`WorkItemRow` and matching `SyncRunRow`, use a two-page
`FixtureSourceConnector` with `batch_size=1`, call `worker.process_next()`,
then assert that the completed parent is no longer pending and exactly one
pending child work item/run exists:

```python
def test_worker_enqueues_successor_run_when_terminal_page_has_more(tmp_path):
    store = _store(tmp_path)
    _seed_work_item(store)
    source = FixtureSourceConnector(_invoices()[:2], batch_size=1)
    worker = WorkerService(
        store,
        sources={"source_a": source},
        targets={"target_a": FakeTargetConnector()},
        sleep_fn=lambda _: None,
    )

    assert worker.process_next() is True

    with Session(store.engine) as session:
        pending = session.execute(
            select(WorkItemRow).where(WorkItemRow.status == "pending")
        ).scalars().all()
        runs = session.execute(select(SyncRunRow)).scalars().all()
    assert len(pending) == 1
    assert len(runs) == 2
    assert pending[0].work_item_id != "w1"
```

- [ ] **Step 2: Run the successor-work test to verify it fails**

Run:

```bash
uv run pytest tests/test_worker.py::test_worker_enqueues_successor_run_when_terminal_page_has_more -q
```

Expected: FAIL because the worker completes the first work item but creates no
pending successor or second run.

- [ ] **Step 3: Write the failing nonterminal-page test**

Add a target that always raises `RetryableSyncError`, process a one-invoice
page that reports `has_more=True`, then assert no successor work item/run is
created and the original work item is still pending:

```python
def test_worker_does_not_enqueue_successor_for_nonterminal_page(tmp_path):
    store = _store(tmp_path)
    _seed_work_item(store)
    worker = WorkerService(
        store,
        sources={"source_a": FixtureSourceConnector(_invoices()[:2], batch_size=1)},
        targets={"target_a": AlwaysRetryTarget()},
        max_attempts=1,
        sleep_fn=lambda _: None,
    )

    assert worker.process_next() is True

    with Session(store.engine) as session:
        pending = session.execute(
            select(WorkItemRow).where(WorkItemRow.status == "pending")
        ).scalars().all()
        runs = session.execute(select(SyncRunRow)).scalars().all()
    assert [item.work_item_id for item in pending] == ["w1"]
    assert len(runs) == 1
```

- [ ] **Step 4: Run the nonterminal-page test to verify it fails**

Run:

```bash
uv run pytest tests/test_worker.py::test_worker_does_not_enqueue_successor_for_nonterminal_page -q
```

Expected: FAIL only if the initial test implementation incorrectly schedules
successors before terminalization; otherwise it establishes the required
unchanged behavior.

- [ ] **Step 5: Add successor creation after a terminal page**

In `WorkerService._process_item()`, after setting the parent work item status
to `"completed"` and updating the parent run, insert the following before
`session.commit()`:

```python
if page.has_more:
    session.flush()
    next_work_item_id = uuid4().hex
    session.add(
        WorkItemRow(
            tenant_id=work_item.tenant_id,
            source_system=work_item.source_system,
            target_system=work_item.target_system,
            work_item_id=next_work_item_id,
            status="pending",
        )
    )
    self.store.create_run(
        work_item.tenant_id,
        work_item.source_system,
        work_item.target_system,
        next_work_item_id,
        status="pending",
        session=session,
    )
```

Add `from uuid import uuid4` to `invoice_sync/services/worker.py`. The
`session.flush()` applies the parent `completed` state before inserting the
child, satisfying the partial unique index for active work. Leave the
nonterminal branch unchanged.

- [ ] **Step 6: Run the worker tests**

Run:

```bash
uv run pytest tests/test_worker.py -q
```

Expected: PASS.

- [ ] **Step 7: Commit**

```bash
git add invoice_sync/services/worker.py tests/test_worker.py
git commit -m "feat: schedule paginated worker successors" \
  -m "Co-authored-by: Copilot <223556219+Copilot@users.noreply.github.com>"
```

### Task 2: Make the main command use scheduler and worker

**Files:**
- Modify: `tests/test_main.py`
- Modify: `main.py`

- [ ] **Step 1: Write the failing production-state CLI test**

Replace the current output-only assertion with state inspection after running
the subprocess. Import `Session`, `TenantRow`, `IntegrationBindingRow`,
`WorkItemRow`, `SyncRunRow`, `SyncAttemptRow`, `IdempotencyLedgerRow`, and
`InvoiceMappingRow`. Open the generated database and assert:

```python
assert session.get(TenantRow, "tenant_a") is not None
assert session.get(IntegrationBindingRow, ("tenant_a", "source_a", "target_a")) is not None
assert session.query(WorkItemRow).filter_by(status="completed").count() == 2
assert session.query(SyncRunRow).filter_by(status="completed").count() == 2
assert session.query(SyncAttemptRow).count() == 4
assert session.query(IdempotencyLedgerRow).filter_by(state="exported").count() == 2
assert session.query(InvoiceMappingRow).count() == 2
```

Keep assertions that the subprocess exits with zero and emits its summary.
The fixture has two invoices and `main.py` currently uses `batch_size=1`, so
two completed work items/runs are expected.

- [ ] **Step 2: Run the main CLI test to verify it fails**

Run:

```bash
uv run pytest tests/test_main.py::test_main_runs_demo_sync -q
```

Expected: FAIL because the direct `sync_tenant()` path does not create tenant,
binding, work item, run, attempt, or ledger rows.

- [ ] **Step 3: Replace direct sync with production orchestration**

In `main.py`, remove the `sync_tenant` import. Add imports for SQLAlchemy
`Session`, `TenantRow`, `IntegrationBindingRow`, `SchedulerService`, and
`WorkerService`. Add:

```python
def _ensure_fixture_binding(store: SQLiteStateStore) -> None:
    with Session(store.engine) as session:
        if session.get(TenantRow, "tenant_a") is None:
            session.add(TenantRow(id="tenant_a", is_active=True))
        if session.get(IntegrationBindingRow, ("tenant_a", "source_a", "target_a")) is None:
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
```

After `store.initialize()`, call `_ensure_fixture_binding(store)`. Construct
the source with `batch_size=1`, target, scheduler, and worker:

```python
source = FixtureSourceConnector(load_fixture_invoices(), batch_size=1)
target = FakeTargetConnector()
scheduler = SchedulerService(store)
worker = WorkerService(
    store,
    sources={"source_a": source},
    targets={"target_a": target},
)
scheduled = scheduler.plan_once()
processed = 0
while worker.process_next():
    processed += 1
print(f"scheduled={scheduled} processed={processed} exported={len(target._exports)}")
```

The loop drains only the child pages created by the initial scheduled work.
It terminates after the final page because the worker does not enqueue a
successor when `has_more` is false.

- [ ] **Step 4: Run the main CLI test to verify it passes**

Run:

```bash
uv run pytest tests/test_main.py::test_main_runs_demo_sync -q
```

Expected: PASS.

- [ ] **Step 5: Commit**

```bash
git add main.py tests/test_main.py
git commit -m "feat: run main through durable worker pipeline" \
  -m "Co-authored-by: Copilot <223556219+Copilot@users.noreply.github.com>"
```

### Task 3: Align the lifecycle demo and documentation

**Files:**
- Modify: `tests/test_demo_lifecycle.py`
- Modify: `demo_lifecycle.py`
- Modify: `README.md`
- Modify: `DELIVERY.md`

- [ ] **Step 1: Write the failing demo assertion**

In `tests/test_demo_lifecycle.py`, add:

```python
assert "sync_runs=2 (status=completed)" in output
```

This asserts that page continuation is visible in the lifecycle demonstration
after the first initial worker run drains the two-page fixture scenario.

- [ ] **Step 2: Run the lifecycle test to verify it fails**

Run:

```bash
uv run pytest tests/test_demo_lifecycle.py::test_demo_lifecycle_shows_all_review_phases -q
```

Expected: FAIL because the current demo processes only the manually scheduled
page, not a worker-created successor.

- [ ] **Step 3: Update the lifecycle flow and docs**

Update `demo_lifecycle.py` to process the successor work item following the
first worker call before reporting the completed-page summary. Retain the
explicit reset/replay and permanent-failure stages, but obtain their queued
work through the same `SchedulerService`/`WorkerService` mechanism.

In `README.md`, replace any description of `main.py` as a direct
`sync_tenant()` demo with: "`main.py` bootstraps the local fixture integration,
plans its work, and drains the worker queue." State that the direct
`sync_tenant()` service remains a lower-level compatibility helper and is not
used by the command entry point.

In `DELIVERY.md`, state that the runnable entry point uses the complete
tenant/binding/work/run/attempt/ledger/mapping/checkpoint workflow.

- [ ] **Step 4: Run affected tests**

Run:

```bash
uv run pytest tests/test_demo_lifecycle.py tests/test_main.py tests/test_worker.py -q
```

Expected: PASS.

- [ ] **Step 5: Commit**

```bash
git add demo_lifecycle.py tests/test_demo_lifecycle.py README.md DELIVERY.md
git commit -m "docs: describe durable main runner" \
  -m "Co-authored-by: Copilot <223556219+Copilot@users.noreply.github.com>"
```

### Task 4: Verify the complete application path

**Files:**
- Verify: `main.py`
- Verify: `demo_lifecycle.py`
- Verify: `tests/`

- [ ] **Step 1: Run the complete suite**

Run:

```bash
uv run pytest -q
```

Expected: PASS with no failures.

- [ ] **Step 2: Run the real entry point in an isolated state file**

Run:

```bash
SYNC_DB_PATH="$(mktemp -d)/sync.db" uv run python main.py
```

Expected: `scheduled=1 processed=2 exported=2`, proving the entry point
scheduled one binding, processed the two fixture pages, and exported both
invoices through the durable worker path.

- [ ] **Step 3: Check formatting and changed files**

Run:

```bash
git diff --check
git status --short
```

Expected: no whitespace errors; only intentional files are modified.
