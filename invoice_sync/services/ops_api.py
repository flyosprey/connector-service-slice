from fastapi import FastAPI
from pydantic import BaseModel, ConfigDict
from sqlalchemy import select
from sqlalchemy.orm import Session

from .reconcile import reconcile_window as run_reconcile_window
from .reconcile import semantic_version_sort_key
from ..repositories.sync_state import (
    IdempotencyLedgerRow,
    InvoiceMappingRow,
    ReconciliationDriftRow,
    SQLiteStateStore,
)


class ReplayInvoiceRequest(BaseModel):
    """Capture replay input for one invoice under a strict tenant/source/target scope."""

    model_config = ConfigDict(frozen=True)

    tenant_id: str
    source_system: str
    source_invoice_id: str
    target_system: str
    semantic_version: str = "v1"


class ReconcileWindowRequest(BaseModel):
    """Capture one reconciliation window request bounded by cursor range and connector scope."""

    model_config = ConfigDict(frozen=True)

    tenant_id: str
    source_system: str
    target_system: str
    start_cursor: str
    end_cursor: str


def load_invoice_events(
    store: SQLiteStateStore,
    tenant_id: str,
    source_system: str,
    source_invoice_id: str,
    target_system: str,
    semantic_version: str | None = None,
) -> list[dict]:
    """Load tenant-scoped ledger, mapping, and drift events for one invoice trace timeline."""
    ledger_filter = [
        IdempotencyLedgerRow.tenant_id == tenant_id,
        IdempotencyLedgerRow.source_system == source_system,
        IdempotencyLedgerRow.source_invoice_id == source_invoice_id,
        IdempotencyLedgerRow.target_system == target_system,
    ]
    if semantic_version is not None:
        ledger_filter.append(IdempotencyLedgerRow.semantic_version == semantic_version)

    with Session(store.engine) as session:
        ledger_rows = session.execute(
            select(IdempotencyLedgerRow).where(*ledger_filter)
        ).scalars().all()
        mapping_row = session.get(
            InvoiceMappingRow,
            (tenant_id, source_system, source_invoice_id, target_system),
        )
        drift_row = session.get(
            ReconciliationDriftRow,
            (tenant_id, source_system, source_invoice_id, target_system),
        )

    events: list[dict] = []
    for row in sorted(ledger_rows, key=lambda item: semantic_version_sort_key(item.semantic_version)):
        events.append(
            {
                "event_type": "ledger",
                "tenant_id": row.tenant_id,
                "source_system": row.source_system,
                "source_invoice_id": row.source_invoice_id,
                "target_system": row.target_system,
                "semantic_version": row.semantic_version,
                "state": row.state,
                "idempotency_key": row.idempotency_key,
                "target_record_id": row.target_record_id,
                "reason": row.reason,
            }
        )
    if mapping_row is not None:
        events.append(
            {
                "event_type": "mapping",
                "tenant_id": mapping_row.tenant_id,
                "source_system": mapping_row.source_system,
                "source_invoice_id": mapping_row.source_invoice_id,
                "target_system": mapping_row.target_system,
                "target_record_id": mapping_row.target_record_id,
                "idempotency_key": mapping_row.idempotency_key,
            }
        )
    if drift_row is not None:
        events.append(
            {
                "event_type": "drift",
                "tenant_id": drift_row.tenant_id,
                "source_system": drift_row.source_system,
                "source_invoice_id": drift_row.source_invoice_id,
                "target_system": drift_row.target_system,
                "drift_type": drift_row.drift_type,
                "status": drift_row.status,
            }
        )
    return events


def create_app(store: SQLiteStateStore) -> FastAPI:
    """Create the FastAPI Ops surface so operators can trace, replay, and reconcile safely."""
    app = FastAPI(title="Invoice Sync Ops API")

    @app.get("/ops/trace")
    def trace(tenant_id: str, source_system: str, source_invoice_id: str, target_system: str) -> dict:
        """Return a strict-scope invoice timeline so operators can inspect state transitions quickly."""
        events = load_invoice_events(
            store,
            tenant_id=tenant_id,
            source_system=source_system,
            source_invoice_id=source_invoice_id,
            target_system=target_system,
        )
        return {
            "tenant_id": tenant_id,
            "source_system": source_system,
            "source_invoice_id": source_invoice_id,
            "target_system": target_system,
            "events": events,
        }

    @app.post("/ops/replay/invoice")
    def replay_invoice(request: ReplayInvoiceRequest) -> dict:
        """Return scoped replay acceptance plus invoice timeline for operator confirmation."""
        events = load_invoice_events(
            store,
            tenant_id=request.tenant_id,
            source_system=request.source_system,
            source_invoice_id=request.source_invoice_id,
            target_system=request.target_system,
            semantic_version=request.semantic_version,
        )
        return {
            "status": "accepted",
            "semantic_version": request.semantic_version,
            "request": request.model_dump(),
            "events": events,
        }

    @app.post("/ops/reconcile/window")
    def reconcile_window(request: ReconcileWindowRequest) -> dict:
        """Run reconciliation for one scoped window and return explicit drift rows."""
        drifts = run_reconcile_window(
            store,
            tenant_id=request.tenant_id,
            source_system=request.source_system,
            target_system=request.target_system,
            start_cursor=request.start_cursor,
            end_cursor=request.end_cursor,
        )
        return {
            "tenant_id": request.tenant_id,
            "source_system": request.source_system,
            "target_system": request.target_system,
            "start_cursor": request.start_cursor,
            "end_cursor": request.end_cursor,
            "drifts": drifts,
        }

    return app
