# Invoice Sync Exercise Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Build a small Python + SQLite invoice sync slice with one source connector, one target connector, tenant-safe incremental sync, idempotent export, traceability, and resumable failure handling.

**Architecture:** Keep connector-specific logic in adapters, shared business rules in the domain and sync engine, and durable state in SQLite. Use a fixture-backed source and a fake target so the test task can prove normalization, duplicate prevention, and resume behavior without needing external services.

**Tech Stack:** Python 3.11, `sqlite3`, `dataclasses`, `typing.Protocol`, `pytest`

---

## File structure

Create a small package instead of keeping everything in `main.py`:

- `main.py` — CLI entrypoint that runs the demo sync.
- `invoice_sync/__init__.py` — package marker and exported types.
- `invoice_sync/domain.py` — unified invoice model and normalization helpers.
- `invoice_sync/errors.py` — retryable and permanent error types.
- `invoice_sync/connectors.py` — connector protocols plus fixture/fake implementations.
- `invoice_sync/storage.py` — SQLite schema and repository methods.
- `invoice_sync/sync.py` — sync orchestration, idempotency, checkpointing, replay behavior.
- `tests/test_domain.py` — normalization and validation tests.
- `tests/test_storage.py` — SQLite repository tests.
- `tests/test_sync.py` — end-to-end sync behavior tests.
- `README.md` — run instructions and what the demo does.
- `docs/decision-record.md` — assumptions, trade-offs, limitations, next steps, AI/tool usage.

---

### Task 1: Create the package skeleton and unified invoice model

**Files:**
- Create: `invoice_sync/__init__.py`
- Create: `invoice_sync/domain.py`
- Create: `tests/test_domain.py`

- [ ] **Step 1: Write the failing test**

```python
from invoice_sync.domain import normalize_invoice_payload


def test_normalize_invoice_payload_handles_numeric_customer_id():
    raw = {
        "id": "inv_1",
        "number": "INV-1",
        "customer": 42,
        "issued_at": "2026-08-01",
        "currency": "EUR",
        "status": "open",
        "lines": [
            {"description": "Consulting", "quantity": 1, "unit_amount": 100.0, "tax_amount": 20.0}
        ],
    }

    invoice = normalize_invoice_payload("tenant_a", "source_a", raw)

    assert invoice.tenant_id == "tenant_a"
    assert invoice.source_system == "source_a"
    assert invoice.source_id == "inv_1"
    assert invoice.customer_ref == "42"
    assert invoice.total_amount == 120.0
```

- [ ] **Step 2: Run test to verify it fails**

Run: `pytest tests/test_domain.py::test_normalize_invoice_payload_handles_numeric_customer_id -v`

Expected: FAIL with `ModuleNotFoundError` or `ImportError` because `invoice_sync.domain` does not exist yet.

- [ ] **Step 3: Write minimal implementation**

```python
from dataclasses import dataclass


@dataclass(frozen=True)
class Invoice:
    tenant_id: str
    source_system: str
    source_id: str
    number: str
    customer_ref: str
    currency: str
    status: str
    total_amount: float


def normalize_invoice_payload(tenant_id: str, source_system: str, raw: dict) -> Invoice:
    total_amount = sum(
        float(line["quantity"]) * float(line["unit_amount"]) + float(line.get("tax_amount", 0.0))
        for line in raw["lines"]
    )
    customer = raw.get("customer")
    customer_ref = str(customer) if customer is not None else "unknown"
    return Invoice(
        tenant_id=tenant_id,
        source_system=source_system,
        source_id=str(raw["id"]),
        number=str(raw["number"]),
        customer_ref=customer_ref,
        currency=str(raw["currency"]),
        status=str(raw["status"]),
        total_amount=total_amount,
    )
```

- [ ] **Step 4: Run test to verify it passes**

Run: `pytest tests/test_domain.py::test_normalize_invoice_payload_handles_numeric_customer_id -v`

Expected: PASS

- [ ] **Step 5: Commit**

```bash
git add invoice_sync/__init__.py invoice_sync/domain.py tests/test_domain.py
git commit -m "feat: add unified invoice normalization"
```

---

### Task 2: Add SQLite state storage for checkpoints and mappings

**Files:**
- Create: `invoice_sync/storage.py`
- Create: `tests/test_storage.py`

- [ ] **Step 1: Write the failing test**

```python
from invoice_sync.storage import SQLiteStateStore


def test_store_persists_checkpoint_and_mapping(tmp_path):
    store = SQLiteStateStore(tmp_path / "sync.db")
    store.initialize()

    store.save_checkpoint("tenant_a", "source_a", "target_a", "cursor_17")
    store.record_mapping(
        tenant_id="tenant_a",
        source_system="source_a",
        source_id="inv_1",
        target_system="target_a",
        target_id="tgt_1",
        idempotency_key="tenant_a:source_a:inv_1",
    )

    assert store.get_checkpoint("tenant_a", "source_a", "target_a") == "cursor_17"
    assert store.get_mapping("tenant_a", "source_a", "inv_1", "target_a") == {
        "target_id": "tgt_1",
        "idempotency_key": "tenant_a:source_a:inv_1",
    }
```

- [ ] **Step 2: Run test to verify it fails**

Run: `pytest tests/test_storage.py::test_store_persists_checkpoint_and_mapping -v`

Expected: FAIL because `SQLiteStateStore` is not implemented yet.

- [ ] **Step 3: Write minimal implementation**

```python
import sqlite3
from pathlib import Path


class SQLiteStateStore:
    def __init__(self, path: Path):
        self.path = Path(path)

    def initialize(self) -> None:
        with sqlite3.connect(self.path) as conn:
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS checkpoints (
                    tenant_id TEXT NOT NULL,
                    source_system TEXT NOT NULL,
                    target_system TEXT NOT NULL,
                    cursor TEXT,
                    PRIMARY KEY (tenant_id, source_system, target_system)
                )
                """
            )
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS mappings (
                    tenant_id TEXT NOT NULL,
                    source_system TEXT NOT NULL,
                    source_id TEXT NOT NULL,
                    target_system TEXT NOT NULL,
                    target_id TEXT NOT NULL,
                    idempotency_key TEXT NOT NULL,
                    PRIMARY KEY (tenant_id, source_system, source_id, target_system)
                )
                """
            )
            conn.commit()

    def save_checkpoint(self, tenant_id: str, source_system: str, target_system: str, cursor: str | None) -> None:
        with sqlite3.connect(self.path) as conn:
            conn.execute(
                """
                INSERT INTO checkpoints (tenant_id, source_system, target_system, cursor)
                VALUES (?, ?, ?, ?)
                ON CONFLICT(tenant_id, source_system, target_system)
                DO UPDATE SET cursor=excluded.cursor
                """,
                (tenant_id, source_system, target_system, cursor),
            )
            conn.commit()

    def get_checkpoint(self, tenant_id: str, source_system: str, target_system: str) -> str | None:
        with sqlite3.connect(self.path) as conn:
            row = conn.execute(
                """
                SELECT cursor FROM checkpoints
                WHERE tenant_id = ? AND source_system = ? AND target_system = ?
                """,
                (tenant_id, source_system, target_system),
            ).fetchone()
            return None if row is None else row[0]

    def record_mapping(self, tenant_id: str, source_system: str, source_id: str, target_system: str, target_id: str, idempotency_key: str) -> None:
        with sqlite3.connect(self.path) as conn:
            conn.execute(
                """
                INSERT OR REPLACE INTO mappings
                (tenant_id, source_system, source_id, target_system, target_id, idempotency_key)
                VALUES (?, ?, ?, ?, ?, ?)
                """,
                (tenant_id, source_system, source_id, target_system, target_id, idempotency_key),
            )
            conn.commit()

    def get_mapping(self, tenant_id: str, source_system: str, source_id: str, target_system: str) -> dict | None:
        with sqlite3.connect(self.path) as conn:
            row = conn.execute(
                """
                SELECT target_id, idempotency_key FROM mappings
                WHERE tenant_id = ? AND source_system = ? AND source_id = ? AND target_system = ?
                """,
                (tenant_id, source_system, source_id, target_system),
            ).fetchone()
            if row is None:
                return None
            return {"target_id": row[0], "idempotency_key": row[1]}
```

- [ ] **Step 4: Run test to verify it passes**

Run: `pytest tests/test_storage.py::test_store_persists_checkpoint_and_mapping -v`

Expected: PASS

- [ ] **Step 5: Commit**

```bash
git add invoice_sync/storage.py tests/test_storage.py
git commit -m "feat: add sqlite sync state store"
```

---

### Task 3: Define connector protocols and fixture/fake adapters

**Files:**
- Create: `invoice_sync/connectors.py`
- Modify: `invoice_sync/domain.py` (add target-facing fields if needed)
- Create: `tests/test_sync.py`

- [ ] **Step 1: Write the failing test**

```python
from invoice_sync.connectors import FixtureSourceConnector, FakeTargetConnector
from invoice_sync.domain import normalize_invoice_payload


def test_fake_target_rejects_duplicate_idempotency_key():
    target = FakeTargetConnector()
    invoice = normalize_invoice_payload("tenant_a", "source_a", {
        "id": "inv_1",
        "number": "INV-1",
        "customer": "cust_1",
        "issued_at": "2026-08-01",
        "currency": "EUR",
        "status": "open",
        "lines": [{"description": "Consulting", "quantity": 1, "unit_amount": 100.0, "tax_amount": 20.0}],
    })

    first = target.export_invoice(invoice, "tenant_a:source_a:inv_1")
    second = target.export_invoice(invoice, "tenant_a:source_a:inv_1")

    assert first["id"] == "tgt_1"
    assert second["id"] == "tgt_1"
    assert target.export_count == 1
```

- [ ] **Step 2: Run test to verify it fails**

Run: `pytest tests/test_sync.py::test_fake_target_rejects_duplicate_idempotency_key -v`

Expected: FAIL because the connector classes do not exist yet.

- [ ] **Step 3: Write minimal implementation**

```python
from dataclasses import dataclass, field


@dataclass
class FixtureSourceConnector:
    items: list[dict]

    def fetch_invoices(self, cursor: str | None) -> tuple[list[dict], str | None]:
        start = 0 if cursor is None else int(cursor)
        batch = self.items[start:start + 100]
        next_cursor = None if start + len(batch) >= len(self.items) else str(start + len(batch))
        return batch, next_cursor


@dataclass
class FakeTargetConnector:
    seen: dict[str, dict] = field(default_factory=dict)
    export_count: int = 0

    def export_invoice(self, invoice, idempotency_key: str) -> dict:
        if idempotency_key in self.seen:
            return self.seen[idempotency_key]
        self.export_count += 1
        record = {"id": f"tgt_{self.export_count}", "idempotency_key": idempotency_key}
        self.seen[idempotency_key] = record
        return record
```

- [ ] **Step 4: Run test to verify it passes**

Run: `pytest tests/test_sync.py::test_fake_target_rejects_duplicate_idempotency_key -v`

Expected: PASS

- [ ] **Step 5: Commit**

```bash
git add invoice_sync/connectors.py tests/test_sync.py
git commit -m "feat: add fixture source and fake target connectors"
```

---

### Task 4: Build the sync engine with idempotency, checkpoints, and retries

**Files:**
- Create: `invoice_sync/errors.py`
- Create: `invoice_sync/sync.py`
- Modify: `tests/test_sync.py`

- [ ] **Step 1: Write the failing test**

```python
import pytest

from invoice_sync.connectors import FixtureSourceConnector, FakeTargetConnector
from invoice_sync.errors import RetryableSyncError
from invoice_sync.storage import SQLiteStateStore
from invoice_sync.sync import sync_tenant


class FlakyTargetConnector(FakeTargetConnector):
    def __init__(self):
        super().__init__()
        self.calls = 0

    def export_invoice(self, invoice, idempotency_key: str) -> dict:
        self.calls += 1
        if self.calls == 1:
            raise RetryableSyncError("temporary upstream outage")
        return super().export_invoice(invoice, idempotency_key)


def test_sync_tenant_retries_retryable_failure_and_advances_checkpoint(tmp_path):
    store = SQLiteStateStore(tmp_path / "sync.db")
    store.initialize()
    source = FixtureSourceConnector(items=[
        {"id": "inv_1", "number": "INV-1", "customer": 42, "issued_at": "2026-08-01", "currency": "EUR", "status": "open", "lines": [{"description": "Consulting", "quantity": 1, "unit_amount": 100.0, "tax_amount": 20.0}]},
        {"id": "inv_2", "number": "INV-2", "customer": 42, "issued_at": "2026-08-02", "currency": "EUR", "status": "open", "lines": [{"description": "Support", "quantity": 1, "unit_amount": 50.0, "tax_amount": 10.0}]},
    ])
    target = FlakyTargetConnector()

    result = sync_tenant("tenant_a", source, target, store, source_system="source_a", target_system="target_a")

    assert result.exported_count == 2
    assert target.export_count == 2
    assert store.get_checkpoint("tenant_a", "source_a", "target_a") == "2"
    assert store.get_mapping("tenant_a", "source_a", "inv_1", "target_a")["target_id"] == "tgt_1"
    assert target.calls == 3
```

- [ ] **Step 2: Run test to verify it fails**

Run: `pytest tests/test_sync.py::test_sync_tenant_retries_retryable_failure_and_advances_checkpoint -v`

Expected: FAIL because `sync_tenant` and `RetryableSyncError` are not implemented yet.

- [ ] **Step 3: Write minimal implementation**

```python
from dataclasses import dataclass

from invoice_sync.domain import normalize_invoice_payload
from invoice_sync.errors import RetryableSyncError


@dataclass(frozen=True)
class SyncResult:
    exported_count: int
    skipped_count: int


def sync_tenant(tenant_id: str, source, target, store, source_system: str, target_system: str) -> SyncResult:
    cursor = store.get_checkpoint(tenant_id, source_system, target_system)
    batch, next_cursor = source.fetch_invoices(cursor)
    exported = 0
    skipped = 0

    for raw in batch:
        invoice = normalize_invoice_payload(tenant_id, source_system, raw)
        mapping = store.get_mapping(tenant_id, source_system, invoice.source_id, target_system)
        if mapping is not None:
            skipped += 1
            continue
        idempotency_key = f"{tenant_id}:{source_system}:{invoice.source_id}"
        record = _export_with_retry(target, invoice, idempotency_key)
        store.record_mapping(tenant_id, source_system, invoice.source_id, target_system, record["id"], idempotency_key)
        exported += 1

    if next_cursor is not None:
        store.save_checkpoint(tenant_id, source_system, target_system, next_cursor)
    else:
        store.save_checkpoint(tenant_id, source_system, target_system, str(len(batch)))

    return SyncResult(exported_count=exported, skipped_count=skipped)


def _export_with_retry(target, invoice, idempotency_key: str) -> dict:
    for attempt in range(3):
        try:
            return target.export_invoice(invoice, idempotency_key)
        except RetryableSyncError:
            if attempt == 2:
                raise
    raise RetryableSyncError("unreachable")
```

- [ ] **Step 4: Run test to verify it passes**

Run: `pytest tests/test_sync.py::test_sync_tenant_retries_retryable_failure_and_advances_checkpoint -v`

Expected: PASS

- [ ] **Step 5: Add one retry/failure test and implementation**

```python
def test_sync_tenant_skips_previously_exported_invoice(tmp_path):
    store = SQLiteStateStore(tmp_path / "sync.db")
    store.initialize()
    source = FixtureSourceConnector(items=[
        {"id": "inv_1", "number": "INV-1", "customer": 42, "issued_at": "2026-08-01", "currency": "EUR", "status": "open", "lines": [{"description": "Consulting", "quantity": 1, "unit_amount": 100.0, "tax_amount": 20.0}]},
    ])
    target = FakeTargetConnector()

    first = sync_tenant("tenant_a", source, target, store, source_system="source_a", target_system="target_a")
    second = sync_tenant("tenant_a", source, target, store, source_system="source_a", target_system="target_a")

    assert first.exported_count == 1
    assert second.exported_count == 0
    assert second.skipped_count == 1
    assert target.export_count == 1
```

Implementation should use the stored mapping to prevent a second export of the same source invoice, even when the sync is replayed.

Run: `pytest tests/test_sync.py -v`

Expected: the retry test and duplicate-skip test both pass.

- [ ] **Step 6: Commit**

```bash
git add invoice_sync/errors.py invoice_sync/sync.py tests/test_sync.py
git commit -m "feat: add sync orchestration and checkpointing"
```

---

### Task 5: Add CLI, README, and decision record

**Files:**
- Modify: `main.py`
- Create: `README.md`
- Create: `docs/decision-record.md`

- [ ] **Step 1: Write the failing test**

```python
from pathlib import Path
import subprocess
import sys


def test_main_runs_demo_sync():
    repo_root = Path(__file__).resolve().parents[1]
    result = subprocess.run(
        [sys.executable, "main.py"],
        cwd=repo_root,
        capture_output=True,
        text=True,
        check=False,
    )

    assert result.returncode == 0
    assert "exported=" in result.stdout
```

The goal is just to prove the CLI can import the package and execute the demo sync path without crashing.

- [ ] **Step 2: Run test to verify it fails**

Run: `pytest tests/test_sync.py::test_main_runs_demo_sync -v`

Expected: FAIL until `main.py` prints the sync summary from the package entrypoint.

- [ ] **Step 3: Write minimal implementation**

```python
from invoice_sync.connectors import FixtureSourceConnector, FakeTargetConnector
from invoice_sync.storage import SQLiteStateStore
from invoice_sync.sync import sync_tenant


def main() -> None:
    store = SQLiteStateStore("sync.db")
    store.initialize()
    source = FixtureSourceConnector(items=[
        {"id": "inv_1", "number": "INV-1", "customer": "cust_1", "issued_at": "2026-08-01", "currency": "EUR", "status": "open", "lines": [{"description": "Consulting", "quantity": 1, "unit_amount": 100.0, "tax_amount": 20.0}]},
        {"id": "inv_2", "number": "INV-2", "customer": "cust_2", "issued_at": "2026-08-02", "currency": "EUR", "status": "open", "lines": [{"description": "Support", "quantity": 1, "unit_amount": 50.0, "tax_amount": 10.0}]},
    ])
    target = FakeTargetConnector()
    result = sync_tenant("tenant_a", source, target, store, "source_a", "target_a")
    print(f"exported={result.exported_count} skipped={result.skipped_count}")


if __name__ == "__main__":
    main()
```

`README.md` should explain:

- how to create a virtualenv,
- how to run `pytest`,
- how to run `python main.py`,
- what the demo covers and what it does not.

`docs/decision-record.md` should include:

- assumptions,
- trade-offs,
- alternatives considered,
- known limitations,
- next production improvements,
- AI and tool usage.

- [ ] **Step 4: Run test to verify it passes**

Run:

```bash
pytest -q
python main.py
```

Expected: all tests pass and the demo sync runs without exceptions.

- [ ] **Step 5: Commit**

```bash
git add main.py README.md docs/decision-record.md
git commit -m "docs: add run instructions and decision record"
```

---

## Final verification

After all tasks are complete, run:

```bash
pytest -q
python main.py
```

Confirm that:

- tenant-scoped sync works,
- duplicate exports are skipped,
- checkpoints advance correctly,
- retryable failures do not corrupt state,
- the docs explain how to run and understand the slice.
