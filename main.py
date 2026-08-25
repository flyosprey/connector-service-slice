from decimal import Decimal
from pathlib import Path
import os
from typing import TYPE_CHECKING

from invoice_sync import FakeTargetConnector, FixtureSourceConnector, Invoice
from invoice_sync.repositories.sync_state import SQLiteStateStore
from invoice_sync.services.sync import sync_tenant

if TYPE_CHECKING:
    from fastapi import FastAPI


def _demo_invoices() -> list[Invoice]:
    """Build sample invoices so the CLI can demonstrate a complete sync without external services."""
    return [
        Invoice(
            tenant_id="tenant_a",
            source_system="source_a",
            source_id="inv_1",
            number="INV-1",
            customer_ref="cust_1",
            currency="EUR",
            status="open",
            total_amount=Decimal("120"),
        ),
        Invoice(
            tenant_id="tenant_a",
            source_system="source_a",
            source_id="inv_2",
            number="INV-2",
            customer_ref="cust_2",
            currency="EUR",
            status="open",
            total_amount=Decimal("60"),
        ),
    ]


def main() -> int:
    """Run the local sync demo so the exercise has a concrete end-to-end entry point."""
    db_path = Path(os.environ.get("SYNC_DB_PATH", "sync.db"))
    store = SQLiteStateStore(db_path)
    store.initialize()
    source = FixtureSourceConnector(_demo_invoices(), batch_size=1)
    target = FakeTargetConnector()
    result = sync_tenant(
        "tenant_a",
        source,
        target,
        store,
        source_system="source_a",
        target_system="target_a",
    )
    print(f"exported={result.exported_count} skipped={result.skipped_count}")
    return 0


def create_api_app() -> "FastAPI":
    """Build the Ops API app using the configured SQLite store so it can run in production-like mode."""
    from invoice_sync.services.ops_api import create_app as create_ops_app

    db_path = Path(os.environ.get("SYNC_DB_PATH", "sync.db"))
    store = SQLiteStateStore(db_path)
    store.initialize()
    return create_ops_app(store)


if __name__ == "__main__":
    raise SystemExit(main())
