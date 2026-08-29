from pathlib import Path
import os

from sqlalchemy import func, select
from sqlalchemy.orm import Session

from invoice_sync import FakeTargetConnector, FixtureSourceConnector, load_fixture_invoices
from invoice_sync.repositories.sync_state import (
    IdempotencyLedgerRow,
    IntegrationBindingRow,
    SQLiteStateStore,
    TenantRow,
)
from invoice_sync.services.scheduler import SchedulerService
from invoice_sync.services.worker import WorkerService


def _ensure_fixture_binding(store: SQLiteStateStore) -> None:
    """Create the local fixture tenant and binding once so main needs no setup."""
    with Session(store.engine) as session:
        if session.get(TenantRow, "tenant_a") is None:
            session.add(TenantRow(id="tenant_a", is_active=True))
        if session.get(
            IntegrationBindingRow,
            ("tenant_a", "source_a", "target_a"),
        ) is None:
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


def main() -> int:
    """Run the local sync demo so the exercise has a concrete end-to-end entry point."""
    db_path = Path(os.environ.get("SYNC_DB_PATH", "sync.db"))
    store = SQLiteStateStore(db_path)
    store.initialize()
    _ensure_fixture_binding(store)

    source = FixtureSourceConnector(load_fixture_invoices(), batch_size=1)
    target = FakeTargetConnector()
    scheduler = SchedulerService(store, sources={"source_a": source})
    worker = WorkerService(
        store,
        sources={"source_a": source},
        targets={"target_a": target},
    )
    with Session(store.engine) as session:
        exported_before = session.scalar(
            select(func.count())
            .select_from(IdempotencyLedgerRow)
            .where(
                IdempotencyLedgerRow.tenant_id == "tenant_a",
                IdempotencyLedgerRow.source_system == "source_a",
                IdempotencyLedgerRow.target_system == "target_a",
                IdempotencyLedgerRow.state == "exported",
            )
        )
    scheduled = scheduler.plan_once()
    processed = 0
    while worker.process_next():
        processed += 1

    with Session(store.engine) as session:
        exported_after = session.scalar(
            select(func.count())
            .select_from(IdempotencyLedgerRow)
            .where(
                IdempotencyLedgerRow.tenant_id == "tenant_a",
                IdempotencyLedgerRow.source_system == "source_a",
                IdempotencyLedgerRow.target_system == "target_a",
                IdempotencyLedgerRow.state == "exported",
            )
        )

    exported = exported_after - exported_before
    print(f"scheduled={scheduled} processed={processed} exported={exported}")
    return 0

if __name__ == "__main__":
    raise SystemExit(main())
