from typing import Protocol

from pydantic import BaseModel, ConfigDict

from ..domain.invoice import Invoice


class InvoiceBatch(BaseModel):
    """Carry a source page of invoices plus the next cursor so pagination stays explicit."""

    model_config = ConfigDict(frozen=True)

    invoices: list[Invoice]
    next_cursor: str | None
    has_more: bool


class ExportedInvoice(BaseModel):
    """Describe a target export result so the fake connector can mirror a real target response."""

    model_config = ConfigDict(frozen=True)

    target_id: str
    idempotency_key: str
    invoice: Invoice


class SourceConnector(Protocol):
    """Define the source contract so the sync engine can fetch invoices without knowing the source API."""

    def fetch_invoices(self, cursor: str | None = None) -> InvoiceBatch: ...


class TargetConnector(Protocol):
    """Define the target contract so export behavior stays swappable across accounting systems."""

    def export_invoice(self, invoice: Invoice, idempotency_key: str) -> ExportedInvoice: ...


