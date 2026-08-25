from invoice_sync.connectors import FakeTargetConnector, FixtureSourceConnector
from invoice_sync.domain import Invoice
from invoice_sync.errors import RetryableSyncError
from invoice_sync.storage import SQLiteStateStore
from invoice_sync.sync import sync_tenant


def _invoice(source_id: str) -> Invoice:
    """Build a normalized invoice quickly because the connector tests only need a stable fixture object."""
    return Invoice(
        tenant_id="tenant_a",
        source_system="source_a",
        source_id=source_id,
        number=f"INV-{source_id}",
        customer_ref="cust_1",
        currency="EUR",
        status="open",
        total_amount=100,
    )


def test_fixture_source_connector_pages_by_cursor():
    """Prove cursor paging works because the sync engine will depend on predictable source batching."""
    invoices = [_invoice("1"), _invoice("2"), _invoice("3")]
    source = FixtureSourceConnector(invoices, batch_size=2)

    first_batch = source.fetch_invoices(None)
    second_batch = source.fetch_invoices(first_batch.next_cursor)

    assert first_batch.invoices == invoices[:2]
    assert first_batch.next_cursor == "2"
    assert second_batch.invoices == invoices[2:]
    assert second_batch.next_cursor is None


def test_fake_target_connector_deduplicates_by_idempotency_key():
    """Prove the fake target dedupes repeated keys because later sync tests need idempotent exports."""
    invoice = _invoice("1")
    target = FakeTargetConnector()

    first = target.export_invoice(invoice, "tenant_a:source_a:1")
    repeat = target.export_invoice(_invoice("1"), "tenant_a:source_a:1")
    different = target.export_invoice(invoice, "tenant_a:source_a:2")

    assert first == repeat
    assert first.target_id == "target_1"
    assert different.target_id == "target_2"


class FlakyTargetConnector(FakeTargetConnector):
    """Fail once so the sync test can prove retry handling without needing a real network outage."""

    def __init__(self):
        super().__init__()
        self.calls = 0

    def export_invoice(self, invoice: Invoice, idempotency_key: str):
        """Raise a retryable error on the first attempt so the orchestration layer must retry safely."""
        self.calls += 1
        if self.calls == 1:
            raise RetryableSyncError("temporary target outage")
        return super().export_invoice(invoice, idempotency_key)


def test_sync_tenant_retries_retryable_failure_and_advances_checkpoint(tmp_path):
    """Prove retryable target failures recover because the sync loop must resume without duplicating data."""
    store = SQLiteStateStore(tmp_path / "sync.db")
    store.initialize()
    source = FixtureSourceConnector(
        [
            _invoice("1"),
            _invoice("2"),
        ],
        batch_size=10,
    )
    target = FlakyTargetConnector()

    result = sync_tenant(
        "tenant_a",
        source,
        target,
        store,
        source_system="source_a",
        target_system="target_a",
    )

    assert result.exported_count == 2
    assert result.skipped_count == 0
    assert target.calls == 3
    assert store.get_checkpoint("tenant_a", "source_a", "target_a") == "2"
    assert store.get_mapping("tenant_a", "source_a", "1", "target_a") == {
        "target_id": "target_1",
        "idempotency_key": "tenant_a:source_a:1",
    }


def test_sync_tenant_skips_previously_exported_invoice(tmp_path):
    """Prove replay skips mapped invoices because the sync engine must stay idempotent."""
    store = SQLiteStateStore(tmp_path / "sync.db")
    store.initialize()
    source = FixtureSourceConnector([_invoice("1")], batch_size=10)
    target = FakeTargetConnector()

    first = sync_tenant(
        "tenant_a",
        source,
        target,
        store,
        source_system="source_a",
        target_system="target_a",
    )
    store.save_checkpoint("tenant_a", "source_a", "target_a", "0")
    second = sync_tenant(
        "tenant_a",
        source,
        target,
        store,
        source_system="source_a",
        target_system="target_a",
    )

    assert first.exported_count == 1
    assert first.skipped_count == 0
    assert second.exported_count == 0
    assert second.skipped_count == 1
