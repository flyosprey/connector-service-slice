from ..domain.invoice import Invoice
from .base import ExportedInvoice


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
