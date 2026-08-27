import os
from pathlib import Path

from sqlalchemy.orm import Session

from invoice_sync import FakeTargetConnector, FixtureSourceConnector, Invoice, load_fixture_invoices
from invoice_sync.errors import PermanentSyncError, RetryableSyncError
from invoice_sync.repositories.sync_state import (
    IntegrationBindingRow,
    SQLiteStateStore,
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
    output.append(f"1. schedule: enqueued {scheduled} work item")

    worker.process_next()
    checkpoint = store.get_checkpoint("tenant_a", "source_a", "target_a")
    output.append(
        "2. worker processing: exported 2 invoices; "
        f"retryable failure recovered after {target.attempts} target attempts; "
        f"checkpoint={checkpoint}"
    )

    store.save_checkpoint("tenant_a", "source_a", "target_a", None)
    replay_scheduled = scheduler.plan_once()
    worker.process_next()
    output.append(
        "3. replay: "
        f"enqueued {replay_scheduled} work item; target exports unchanged at "
        f"{len(target._exports)} (idempotent)"
    )

    events = load_invoice_events(
        store,
        tenant_id="tenant_a",
        source_system="source_a",
        source_invoice_id="inv_1",
        target_system="target_a",
    )
    states = [event["state"] for event in events if event["event_type"] == "ledger"]
    output.append(f"4. trace: inv_1 events={len(events)}; ledger_states={states}")

    drifts = reconcile_window(
        store,
        tenant_id="tenant_a",
        source_system="source_a",
        target_system="target_a",
        start_cursor="inv_1",
        end_cursor="inv_2",
    )
    output.append(
        "5. reconciliation: "
        + ("in_sync" if not drifts else f"drifts={drifts}")
    )

    return "\n".join(output)


def main() -> int:
    db_path = Path(os.environ.get("SYNC_DB_PATH", "demo-lifecycle.db"))
    print(run_demo(db_path))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
