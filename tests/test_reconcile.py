from sqlalchemy.orm import Session

from invoice_sync.services.reconcile import classify_drift, reconcile_window
from invoice_sync.repositories.sync_state import (
    IdempotencyLedgerRow,
    InvoiceMappingRow,
    ReconciliationDriftRow,
    SQLiteStateStore,
)


def _store(tmp_path):
    """Build an isolated store so reconciliation tests can verify strict tenant-scoped queries."""
    store = SQLiteStateStore(tmp_path / "reconcile.db")
    store.initialize()
    return store


def test_classify_drift_covers_core_states():
    """Prove drift classification stays explicit for mapping and ledger state combinations."""
    assert classify_drift("inv_1", has_mapping=False, target_state=None) == "missing_in_target"
    assert classify_drift("inv_1", has_mapping=True, target_state="exported") == "in_sync"
    assert classify_drift("inv_1", has_mapping=True, target_state=None) == "mapping_mismatch"
    assert classify_drift("inv_1", has_mapping=True, target_state="retryable") == "stale_after_source_change"


def test_reconcile_window_respects_tenant_source_target_scope(tmp_path):
    """Prove reconciliation returns drifts only for the requested tenant/source/target keyspace."""
    store = _store(tmp_path)
    with Session(store.engine) as session:
        session.add_all(
            [
                IdempotencyLedgerRow(
                    tenant_id="tenant_a",
                    source_system="source_a",
                    source_invoice_id="inv_1",
                    target_system="target_a",
                    semantic_version="v1",
                    state="exported",
                    idempotency_key="tenant_a:source_a:inv_1:v1",
                    target_record_id="target_1",
                    reason=None,
                ),
                IdempotencyLedgerRow(
                    tenant_id="tenant_a",
                    source_system="source_a",
                    source_invoice_id="inv_2",
                    target_system="target_a",
                    semantic_version="v1",
                    state="retryable",
                    idempotency_key="tenant_a:source_a:inv_2:v1",
                    target_record_id=None,
                    reason="temporary outage",
                ),
                IdempotencyLedgerRow(
                    tenant_id="tenant_b",
                    source_system="source_a",
                    source_invoice_id="inv_2",
                    target_system="target_a",
                    semantic_version="v1",
                    state="exported",
                    idempotency_key="tenant_b:source_a:inv_2:v1",
                    target_record_id="target_x",
                    reason=None,
                ),
                InvoiceMappingRow(
                    tenant_id="tenant_a",
                    source_system="source_a",
                    source_invoice_id="inv_1",
                    target_system="target_a",
                    target_record_id="target_1",
                    idempotency_key="tenant_a:source_a:inv_1:v1",
                ),
                InvoiceMappingRow(
                    tenant_id="tenant_a",
                    source_system="source_a",
                    source_invoice_id="inv_3",
                    target_system="target_a",
                    target_record_id="target_3",
                    idempotency_key="tenant_a:source_a:inv_3:v1",
                ),
            ]
        )
        session.commit()

    drifts = reconcile_window(
        store,
        tenant_id="tenant_a",
        source_system="source_a",
        target_system="target_a",
        start_cursor="inv_1",
        end_cursor="inv_3",
    )

    assert {(item["source_invoice_id"], item["drift_type"]) for item in drifts} == {
        ("inv_2", "missing_in_target"),
        ("inv_3", "mapping_mismatch"),
    }


def test_reconcile_window_uses_semantic_version_order_not_lexicographic(tmp_path):
    """Prove v10 wins over v2 so drift reflects the true latest semantic state."""
    store = _store(tmp_path)
    with Session(store.engine) as session:
        session.add_all(
            [
                IdempotencyLedgerRow(
                    tenant_id="tenant_a",
                    source_system="source_a",
                    source_invoice_id="inv_10",
                    target_system="target_a",
                    semantic_version="v2",
                    state="retryable",
                    idempotency_key="tenant_a:source_a:inv_10:v2",
                    target_record_id=None,
                    reason="temporary outage",
                ),
                IdempotencyLedgerRow(
                    tenant_id="tenant_a",
                    source_system="source_a",
                    source_invoice_id="inv_10",
                    target_system="target_a",
                    semantic_version="v10",
                    state="exported",
                    idempotency_key="tenant_a:source_a:inv_10:v10",
                    target_record_id="target_10",
                    reason=None,
                ),
                InvoiceMappingRow(
                    tenant_id="tenant_a",
                    source_system="source_a",
                    source_invoice_id="inv_10",
                    target_system="target_a",
                    target_record_id="target_10",
                    idempotency_key="tenant_a:source_a:inv_10:v10",
                ),
            ]
        )
        session.commit()

    drifts = reconcile_window(
        store,
        tenant_id="tenant_a",
        source_system="source_a",
        target_system="target_a",
        start_cursor="inv_10",
        end_cursor="inv_10",
    )

    assert drifts == []


def test_reconcile_window_closes_existing_drift_when_invoice_becomes_in_sync(tmp_path):
    """Prove reconciliation closes prior open drift rows when latest state is in sync."""
    store = _store(tmp_path)
    with Session(store.engine) as session:
        session.add_all(
            [
                IdempotencyLedgerRow(
                    tenant_id="tenant_a",
                    source_system="source_a",
                    source_invoice_id="inv_7",
                    target_system="target_a",
                    semantic_version="v2",
                    state="exported",
                    idempotency_key="tenant_a:source_a:inv_7:v2",
                    target_record_id="target_7",
                    reason=None,
                ),
                InvoiceMappingRow(
                    tenant_id="tenant_a",
                    source_system="source_a",
                    source_invoice_id="inv_7",
                    target_system="target_a",
                    target_record_id="target_7",
                    idempotency_key="tenant_a:source_a:inv_7:v2",
                ),
                ReconciliationDriftRow(
                    tenant_id="tenant_a",
                    source_system="source_a",
                    source_invoice_id="inv_7",
                    target_system="target_a",
                    drift_type="missing_in_target",
                    status="open",
                ),
            ]
        )
        session.commit()

    drifts = reconcile_window(
        store,
        tenant_id="tenant_a",
        source_system="source_a",
        target_system="target_a",
        start_cursor="inv_7",
        end_cursor="inv_7",
    )

    assert drifts == []
    with Session(store.engine) as session:
        row = session.get(
            ReconciliationDriftRow,
            ("tenant_a", "source_a", "inv_7", "target_a"),
        )

    assert row is not None
    assert row.status == "closed"
