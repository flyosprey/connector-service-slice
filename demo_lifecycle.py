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


def _seed_tenant(store: SQLiteStateStore) -> None:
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


def run_demo(db_path: Path) -> str:
    """Run and describe the complete invoice lifecycle using durable local state."""
    output: list[str] = []
    store = SQLiteStateStore(db_path)
    store.initialize()
    _seed_tenant(store)

    source = FixtureSourceConnector(load_fixture_invoices(), batch_size=2)
    target = RetryOnceTarget()
    scheduler = SchedulerService(store)
    worker = WorkerService(
        store,
        sources={"source_a": source},
        targets={"target_a": target},
        sleep_fn=lambda _: None,
        random_fn=lambda: 0.0,
    )

    output.append("Invoice lifecycle demonstration")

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


def main() -> int:
    db_path = Path(os.environ.get("SYNC_DB_PATH", "demo-lifecycle.db"))
    print(run_demo(db_path))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
