from sqlalchemy import select
from sqlalchemy.dialects.sqlite import insert as sqlite_insert
from sqlalchemy.orm import Session

from .storage import (
    IdempotencyLedgerRow,
    InvoiceMappingRow,
    ReconciliationDriftRow,
    SQLiteStateStore,
)


def classify_drift(source_invoice_id: str, has_mapping: bool, target_state: str | None) -> str:
    """Classify reconciliation drift so operators can decide replay vs manual remediation quickly."""
    if not has_mapping:
        return "missing_in_target"
    if target_state is None:
        return "mapping_mismatch"
    if target_state == "exported":
        return "in_sync"
    if target_state in {"claimed", "retryable", "verification_needed", "permanent_failure"}:
        return "stale_after_source_change"
    return "duplicate_detected"


def reconcile_window(
    store: SQLiteStateStore,
    tenant_id: str,
    source_system: str,
    target_system: str,
    start_cursor: str,
    end_cursor: str,
) -> list[dict]:
    """Reconcile one scoped invoice-id window using strict tenant/source/target filters in every query."""
    with Session(store.engine) as session:
        ledger_rows = session.execute(
            select(IdempotencyLedgerRow).where(
                IdempotencyLedgerRow.tenant_id == tenant_id,
                IdempotencyLedgerRow.source_system == source_system,
                IdempotencyLedgerRow.target_system == target_system,
                IdempotencyLedgerRow.source_invoice_id >= start_cursor,
                IdempotencyLedgerRow.source_invoice_id <= end_cursor,
            )
        ).scalars().all()
        mapping_rows = session.execute(
            select(InvoiceMappingRow).where(
                InvoiceMappingRow.tenant_id == tenant_id,
                InvoiceMappingRow.source_system == source_system,
                InvoiceMappingRow.target_system == target_system,
                InvoiceMappingRow.source_invoice_id >= start_cursor,
                InvoiceMappingRow.source_invoice_id <= end_cursor,
            )
        ).scalars().all()

        mapping_ids = {row.source_invoice_id for row in mapping_rows}
        best_state_by_invoice: dict[str, str | None] = {}
        for row in sorted(ledger_rows, key=lambda item: item.semantic_version, reverse=True):
            best_state_by_invoice.setdefault(row.source_invoice_id, row.state)

        invoice_ids = sorted({*best_state_by_invoice.keys(), *mapping_ids})
        drift_rows: list[dict] = []
        for source_invoice_id in invoice_ids:
            has_mapping = source_invoice_id in mapping_ids
            target_state = best_state_by_invoice.get(source_invoice_id)
            drift_type = classify_drift(source_invoice_id, has_mapping=has_mapping, target_state=target_state)
            if drift_type == "in_sync":
                continue

            drift_record = {
                "tenant_id": tenant_id,
                "source_system": source_system,
                "source_invoice_id": source_invoice_id,
                "target_system": target_system,
                "drift_type": drift_type,
            }
            drift_rows.append(drift_record)
            stmt = sqlite_insert(ReconciliationDriftRow).values(
                tenant_id=tenant_id,
                source_system=source_system,
                source_invoice_id=source_invoice_id,
                target_system=target_system,
                drift_type=drift_type,
                status="open",
            )
            stmt = stmt.on_conflict_do_update(
                index_elements=["tenant_id", "source_system", "source_invoice_id", "target_system"],
                set_={"drift_type": stmt.excluded.drift_type, "status": "open"},
            )
            session.execute(stmt)

        session.commit()
        return drift_rows
