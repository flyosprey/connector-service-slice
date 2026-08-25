from decimal import Decimal
from typing import Any

from pydantic import BaseModel, ConfigDict


class Invoice(BaseModel):
    """A normalized invoice record used by the shared sync flow, so connectors stay isolated."""

    model_config = ConfigDict(frozen=True)

    tenant_id: str
    source_system: str
    source_id: str
    number: str
    customer_ref: str
    currency: str
    status: str
    total_amount: Decimal


def normalize_invoice_payload(tenant_id: str, source_system: str, raw: dict[str, Any]) -> Invoice:
    """Convert a source payload into the shared invoice model so downstream code sees one shape."""
    return Invoice(
        tenant_id=str(tenant_id),
        source_system=str(source_system),
        source_id=str(raw["id"]),
        number=str(raw["number"]),
        customer_ref=_normalize_customer_ref(raw.get("customer")),
        currency=str(raw["currency"]),
        status=str(raw["status"]),
        total_amount=_sum_total_amount(raw.get("lines", [])),
    )


def _normalize_customer_ref(customer: Any) -> str:
    """Turn any customer identifier shape into a string so tenant sync logic can compare it safely."""
    if customer is None:
        return ""
    if isinstance(customer, dict):
        for key in ("id", "ref", "reference", "number"):
            value = customer.get(key)
            if value is not None:
                return str(value)
    return str(customer)


def _sum_total_amount(lines: list[dict[str, Any]]) -> Decimal:
    """Calculate invoice totals with Decimal so money math stays stable for accounting data."""
    total = Decimal("0")
    for line in lines:
        quantity = Decimal(str(line["quantity"]))
        unit_amount = Decimal(str(line["unit_amount"]))
        tax_amount = Decimal(str(line.get("tax_amount", 0.0)))
        total += quantity * unit_amount + tax_amount
    return total
