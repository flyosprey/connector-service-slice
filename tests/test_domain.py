from decimal import Decimal

from invoice_sync.models import normalize_invoice_payload


def test_normalize_invoice_payload_handles_numeric_customer_id():
    """Prove numeric customer refs are normalized because source systems do not agree on identifier types."""
    raw = {
        "id": "inv_1",
        "number": "INV-1",
        "customer": 42,
        "issued_at": "2026-08-01",
        "currency": "EUR",
        "status": "open",
        "lines": [
            {
                "description": "Consulting",
                "quantity": 1,
                "unit_amount": 100.0,
                "tax_amount": 20.0,
            }
        ],
    }

    invoice = normalize_invoice_payload("tenant_a", "source_a", raw)

    assert invoice.tenant_id == "tenant_a"
    assert invoice.source_system == "source_a"
    assert invoice.source_id == "inv_1"
    assert invoice.customer_ref == "42"
    assert invoice.total_amount == Decimal("120")


def test_normalize_invoice_payload_captures_core_fields_and_sums_lines():
    """Prove normalization keeps the core invoice shape because downstream sync relies on one model."""
    raw = {
        "id": 7,
        "number": "INV-7",
        "customer": {"id": 99},
        "currency": "USD",
        "status": "paid",
        "lines": [
            {"quantity": 2, "unit_amount": 10, "tax_amount": 1.5},
            {"quantity": 1, "unit_amount": 5, "tax_amount": 0},
        ],
    }

    invoice = normalize_invoice_payload("tenant_b", "source_b", raw)

    assert invoice.tenant_id == "tenant_b"
    assert invoice.source_system == "source_b"
    assert invoice.source_id == "7"
    assert invoice.number == "INV-7"
    assert invoice.customer_ref == "99"
    assert invoice.currency == "USD"
    assert invoice.status == "paid"
    assert invoice.total_amount == Decimal("26.5")
