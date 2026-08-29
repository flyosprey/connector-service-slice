import os
import subprocess
import sys
from pathlib import Path

from sqlalchemy import func, select
from sqlalchemy.orm import Session

from invoice_sync.repositories.sync_state import (
    IdempotencyLedgerRow,
    IntegrationBindingRow,
    InvoiceMappingRow,
    SQLiteStateStore,
    SyncAttemptRow,
    SyncRunRow,
    TenantRow,
    WorkItemRow,
)


def test_main_runs_demo_sync(tmp_path):
    """Prove the CLI runs fixture exports through the durable scheduler and worker path."""
    repo_root = Path(__file__).resolve().parents[1]
    db_path = tmp_path / "sync.db"
    env = {**os.environ, "SYNC_DB_PATH": str(db_path)}

    result = subprocess.run(
        [sys.executable, "main.py"],
        cwd=repo_root,
        env=env,
        capture_output=True,
        text=True,
        check=False,
    )

    assert result.returncode == 0
    assert result.stdout.strip() == "scheduled=1 processed=3 exported=3"

    store = SQLiteStateStore(db_path)
    with Session(store.engine) as session:
        tenant = session.get(TenantRow, "tenant_a")
        binding = session.get(
            IntegrationBindingRow,
            ("tenant_a", "source_a", "target_a"),
        )
        completed_work_items = session.scalar(
            select(func.count())
            .select_from(WorkItemRow)
            .where(WorkItemRow.status == "completed")
        )
        completed_runs = session.scalar(
            select(func.count())
            .select_from(SyncRunRow)
            .where(SyncRunRow.status == "completed")
        )
        attempts = session.scalar(select(func.count()).select_from(SyncAttemptRow))
        exported_ledger_entries = session.scalar(
            select(func.count())
            .select_from(IdempotencyLedgerRow)
            .where(IdempotencyLedgerRow.state == "exported")
        )
        mappings = session.scalar(select(func.count()).select_from(InvoiceMappingRow))

    assert tenant is not None
    assert tenant.is_active is True
    assert binding is not None
    assert binding.is_active is True
    assert completed_work_items == 3
    assert completed_runs == 3
    assert attempts == 6
    assert exported_ledger_entries == 3
    assert mappings == 3

    repeated = subprocess.run(
        [sys.executable, "main.py"],
        cwd=repo_root,
        env=env,
        capture_output=True,
        text=True,
        check=False,
    )

    assert repeated.returncode == 0
    assert repeated.stdout.strip() == "scheduled=0 processed=0 exported=0"

    with Session(store.engine) as session:
        repeated_completed_work_items = session.scalar(
            select(func.count())
            .select_from(WorkItemRow)
            .where(WorkItemRow.status == "completed")
        )
        repeated_completed_runs = session.scalar(
            select(func.count())
            .select_from(SyncRunRow)
            .where(SyncRunRow.status == "completed")
        )
        repeated_attempts = session.scalar(select(func.count()).select_from(SyncAttemptRow))

    assert repeated_completed_work_items == completed_work_items
    assert repeated_completed_runs == completed_runs
    assert repeated_attempts == attempts
