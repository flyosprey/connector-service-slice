from sqlalchemy.orm import Session

from invoice_sync.ops_api import ReconcileWindowRequest, ReplayInvoiceRequest, create_app
from invoice_sync.storage import (
    IdempotencyLedgerRow,
    InvoiceMappingRow,
    ReconciliationDriftRow,
    SQLiteStateStore,
)


def _store(tmp_path):
    """Create isolated state so Ops API tests can assert query scoping and response shape."""
    store = SQLiteStateStore(tmp_path / "ops.db")
    store.initialize()
    return store


def _resolve_endpoint(app, path: str, method: str):
    """Resolve a FastAPI path operation function so tests can validate behavior without HTTP clients."""
    for route in app.router.routes:
        if getattr(route, "path", None) == path and method in getattr(route, "methods", set()):
            return route.endpoint
    raise AssertionError(f"endpoint {method} {path} not found")


def test_trace_endpoint_returns_invoice_timeline(tmp_path):
    """Prove trace returns tenant-scoped timeline events for one invoice and target binding."""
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
                    tenant_id="tenant_b",
                    source_system="source_a",
                    source_invoice_id="inv_1",
                    target_system="target_a",
                    semantic_version="v1",
                    state="retryable",
                    idempotency_key="tenant_b:source_a:inv_1:v1",
                    target_record_id=None,
                    reason="transient",
                ),
                InvoiceMappingRow(
                    tenant_id="tenant_a",
                    source_system="source_a",
                    source_invoice_id="inv_1",
                    target_system="target_a",
                    target_record_id="target_1",
                    idempotency_key="tenant_a:source_a:inv_1:v1",
                ),
                ReconciliationDriftRow(
                    tenant_id="tenant_a",
                    source_system="source_a",
                    source_invoice_id="inv_1",
                    target_system="target_a",
                    drift_type="missing_in_target",
                    status="open",
                ),
            ]
        )
        session.commit()

    app = create_app(store)
    trace = _resolve_endpoint(app, "/ops/trace", "GET")
    body = trace(
        tenant_id="tenant_a",
        source_system="source_a",
        source_invoice_id="inv_1",
        target_system="target_a",
    )

    assert body["tenant_id"] == "tenant_a"
    assert body["source_system"] == "source_a"
    assert body["source_invoice_id"] == "inv_1"
    assert body["target_system"] == "target_a"
    assert {event["event_type"] for event in body["events"]} == {"ledger", "mapping", "drift"}
    assert all(event.get("tenant_id") != "tenant_b" for event in body["events"])


def test_replay_invoice_endpoint_returns_scoped_trace(tmp_path):
    """Prove replay endpoint returns scoped timeline so operators can safely inspect replay intent."""
    store = _store(tmp_path)
    with Session(store.engine) as session:
        session.add(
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
            )
        )
        session.commit()

    app = create_app(store)
    replay = _resolve_endpoint(app, "/ops/replay/invoice", "POST")
    body = replay(
        ReplayInvoiceRequest(
            tenant_id="tenant_a",
            source_system="source_a",
            source_invoice_id="inv_2",
            target_system="target_a",
            semantic_version="v1",
        )
    )

    assert body["status"] == "accepted"
    assert body["request"]["tenant_id"] == "tenant_a"
    assert body["request"]["source_system"] == "source_a"
    assert body["request"]["target_system"] == "target_a"
    assert any(event["event_type"] == "ledger" for event in body["events"])


def test_reconcile_window_endpoint_returns_drift_report(tmp_path):
    """Prove endpoint computes reconciliation drift report for one strict tenant/source/target window."""
    store = _store(tmp_path)
    with Session(store.engine) as session:
        session.add_all(
            [
                IdempotencyLedgerRow(
                    tenant_id="tenant_a",
                    source_system="source_a",
                    source_invoice_id="inv_3",
                    target_system="target_a",
                    semantic_version="v1",
                    state="retryable",
                    idempotency_key="tenant_a:source_a:inv_3:v1",
                    target_record_id=None,
                    reason="temporary outage",
                ),
                IdempotencyLedgerRow(
                    tenant_id="tenant_a",
                    source_system="source_b",
                    source_invoice_id="inv_3",
                    target_system="target_a",
                    semantic_version="v1",
                    state="retryable",
                    idempotency_key="tenant_a:source_b:inv_3:v1",
                    target_record_id=None,
                    reason="temporary outage",
                ),
            ]
        )
        session.commit()

    app = create_app(store)
    reconcile = _resolve_endpoint(app, "/ops/reconcile/window", "POST")
    body = reconcile(
        ReconcileWindowRequest(
            tenant_id="tenant_a",
            source_system="source_a",
            target_system="target_a",
            start_cursor="inv_3",
            end_cursor="inv_3",
        )
    )

    assert body["tenant_id"] == "tenant_a"
    assert body["source_system"] == "source_a"
    assert body["target_system"] == "target_a"
    assert body["drifts"] == [
        {
            "tenant_id": "tenant_a",
            "source_system": "source_a",
            "source_invoice_id": "inv_3",
            "target_system": "target_a",
            "drift_type": "missing_in_target",
        }
    ]
