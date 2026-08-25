import re

from sqlalchemy import select
from sqlalchemy.dialects.sqlite import insert as sqlite_insert
from sqlalchemy.orm import Session

from ..repositories.sync_state import (
    IdempotencyLedgerRow,
    InvoiceMappingRow,
    ReconciliationDriftRow,
    SQLiteStateStore,
)


def _natural_sort_key(value: str) -> tuple[tuple[int, ...], str]:
    """Build a numeric-aware sort key so ids like inv_10 sort after inv_2."""
    normalized = value.strip().lower()
    numeric_parts = tuple(int(part) for part in re.findall(r"\d+", normalized))
    return numeric_parts, normalized


def semantic_version_sort_key(value: str) -> tuple[tuple[int, ...], str]:
    """Build a semantic-version sort key that avoids lexicographic ordering mistakes."""
    normalized = value.strip().lower()
    if normalized.startswith("v"):
        normalized = normalized[1:]
    numeric_parts = tuple(int(part) for part in re.findall(r"\d+", normalized))
    return numeric_parts, normalized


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
            )
        ).scalars().all()
        mapping_rows = session.execute(
            select(InvoiceMappingRow).where(
                InvoiceMappingRow.tenant_id == tenant_id,
                InvoiceMappingRow.source_system == source_system,
                InvoiceMappingRow.target_system == target_system,
            )
        ).scalars().all()
        start_key = _natural_sort_key(start_cursor)
        end_key = _natural_sort_key(end_cursor)
        if start_key > end_key:
            start_key, end_key = end_key, start_key

        ledger_rows = [
            row
            for row in ledger_rows
            if start_key <= _natural_sort_key(row.source_invoice_id) <= end_key
        ]
        mapping_rows = [
            row
            for row in mapping_rows
            if start_key <= _natural_sort_key(row.source_invoice_id) <= end_key
        ]

        mapping_ids = {row.source_invoice_id for row in mapping_rows}
        best_state_by_invoice: dict[str, str | None] = {}
        for row in sorted(
            ledger_rows,
            key=lambda item: semantic_version_sort_key(item.semantic_version),
            reverse=True,
        ):
            best_state_by_invoice.setdefault(row.source_invoice_id, row.state)

        invoice_ids = sorted(
            {*best_state_by_invoice.keys(), *mapping_ids},
            key=_natural_sort_key,
        )
        drift_rows: list[dict] = []
        for source_invoice_id in invoice_ids:
            has_mapping = source_invoice_id in mapping_ids
            target_state = best_state_by_invoice.get(source_invoice_id)
            drift_type = classify_drift(source_invoice_id, has_mapping=has_mapping, target_state=target_state)
            existing_drift = session.get(
                ReconciliationDriftRow,
                (tenant_id, source_system, source_invoice_id, target_system),
            )
            if drift_type == "in_sync":
                if existing_drift is not None:
                    existing_drift.drift_type = drift_type
                    existing_drift.status = "closed"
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
