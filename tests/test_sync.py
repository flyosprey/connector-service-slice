from invoice_sync.connectors import FakeTargetConnector, FixtureSourceConnector
from invoice_sync.domain import Invoice


def _invoice(source_id: str) -> Invoice:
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
    invoices = [_invoice("1"), _invoice("2"), _invoice("3")]
    source = FixtureSourceConnector(invoices, batch_size=2)

    first_batch = source.fetch_invoices(None)
    second_batch = source.fetch_invoices(first_batch.next_cursor)

    assert first_batch.invoices == invoices[:2]
    assert first_batch.next_cursor == "2"
    assert second_batch.invoices == invoices[2:]
    assert second_batch.next_cursor is None


def test_fake_target_connector_deduplicates_by_idempotency_key():
    invoice = _invoice("1")
    target = FakeTargetConnector()

    first = target.export_invoice(invoice, "tenant_a:source_a:1")
    repeat = target.export_invoice(_invoice("1"), "tenant_a:source_a:1")
    different = target.export_invoice(invoice, "tenant_a:source_a:2")

    assert first == repeat
    assert first.target_id == "target_1"
    assert different.target_id == "target_2"
