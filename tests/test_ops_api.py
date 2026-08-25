from fastapi.testclient import TestClient
from sqlalchemy.orm import Session

from invoice_sync.services.ops_api import create_app
from invoice_sync.repositories.sync_state import (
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

    client = TestClient(create_app(store))
    response = client.get(
        "/ops/trace",
        params={
            "tenant_id": "tenant_a",
            "source_system": "source_a",
            "source_invoice_id": "inv_1",
            "target_system": "target_a",
        },
    )

    assert response.status_code == 200
    body = response.json()
    assert body["tenant_id"] == "tenant_a"
    assert body["source_system"] == "source_a"
    assert body["source_invoice_id"] == "inv_1"
    assert body["target_system"] == "target_a"
    assert {event["event_type"] for event in body["events"]} == {"ledger", "mapping", "drift"}
    assert all(event.get("tenant_id") != "tenant_b" for event in body["events"])


def test_replay_invoice_endpoint_filters_by_semantic_version(tmp_path):
    """Prove replay applies semantic_version in query/result instead of ignoring the requested version."""
    store = _store(tmp_path)
    with Session(store.engine) as session:
        session.add_all(
            [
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
                    tenant_id="tenant_a",
                    source_system="source_a",
                    source_invoice_id="inv_2",
                    target_system="target_a",
                    semantic_version="v2",
                    state="exported",
                    idempotency_key="tenant_a:source_a:inv_2:v2",
                    target_record_id="target_2",
                    reason=None,
                ),
            ]
        )
        session.commit()

    client = TestClient(create_app(store))
    response = client.post(
        "/ops/replay/invoice",
        json={
            "tenant_id": "tenant_a",
            "source_system": "source_a",
            "source_invoice_id": "inv_2",
            "target_system": "target_a",
            "semantic_version": "v2",
        },
    )

    assert response.status_code == 200
    body = response.json()
    assert body["status"] == "accepted"
    assert body["request"]["semantic_version"] == "v2"
    assert body["semantic_version"] == "v2"
    ledger_events = [event for event in body["events"] if event["event_type"] == "ledger"]
    assert len(ledger_events) == 1
    assert ledger_events[0]["semantic_version"] == "v2"


def test_replay_invoice_endpoint_validates_payload(tmp_path):
    """Prove replay endpoint enforces request schema and returns 422 for invalid payloads."""
    store = _store(tmp_path)
    client = TestClient(create_app(store))

    response = client.post(
        "/ops/replay/invoice",
        json={
            "tenant_id": "tenant_a",
            "source_system": "source_a",
            "target_system": "target_a",
            "semantic_version": "v2",
        },
    )

    assert response.status_code == 422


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

    client = TestClient(create_app(store))
    response = client.post(
        "/ops/reconcile/window",
        json={
            "tenant_id": "tenant_a",
            "source_system": "source_a",
            "target_system": "target_a",
            "start_cursor": "inv_3",
            "end_cursor": "inv_3",
        },
    )

    assert response.status_code == 200
    body = response.json()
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


def test_reconcile_window_endpoint_validates_payload(tmp_path):
    """Prove reconcile endpoint returns 422 when required cursor fields are missing."""
    store = _store(tmp_path)
    client = TestClient(create_app(store))

    response = client.post(
        "/ops/reconcile/window",
        json={
            "tenant_id": "tenant_a",
            "source_system": "source_a",
            "target_system": "target_a",
            "end_cursor": "inv_3",
        },
    )

    assert response.status_code == 422
