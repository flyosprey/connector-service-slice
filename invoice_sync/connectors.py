from typing import Protocol

from pydantic import BaseModel, ConfigDict

from .domain import Invoice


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


class FixtureSourceConnector:
    """Serve invoices from memory so tests can drive paging without external fixtures or I/O."""

    def __init__(self, invoices: list[Invoice], batch_size: int = 100):
        """Store a local invoice list and batch size so pagination is deterministic in tests."""
        self._invoices = list(invoices)
        self._batch_size = batch_size

    def fetch_invoices(self, cursor: str | None = None) -> InvoiceBatch:
        """Return the next invoice page and cursor so the sync loop can resume predictably."""
        start = int(cursor or 0)
        end = min(start + self._batch_size, len(self._invoices))
        next_cursor = str(end)
        return InvoiceBatch(
            invoices=self._invoices[start:end],
            next_cursor=next_cursor,
            has_more=end < len(self._invoices),
        )


class FakeTargetConnector:
    """Pretend to export invoices while deduping by idempotency key so sync tests stay realistic."""

    def __init__(self):
        """Initialize in-memory export state so repeated exports can be detected cheaply."""
        self._exports: dict[str, ExportedInvoice] = {}
        self._next_target_id = 1

    def export_invoice(self, invoice: Invoice, idempotency_key: str) -> ExportedInvoice:
        """Return the same record for duplicate keys so the sync engine can prove idempotency."""
        existing = self._exports.get(idempotency_key)
        if existing is not None:
            return existing

        record = ExportedInvoice(
            target_id=f"target_{self._next_target_id}",
            idempotency_key=idempotency_key,
            invoice=invoice,
        )
        self._exports[idempotency_key] = record
        self._next_target_id += 1
        return record


__all__ = [
    "ExportedInvoice",
    "FakeTargetConnector",
    "FixtureSourceConnector",
    "InvoiceBatch",
    "SourceConnector",
    "TargetConnector",
]
