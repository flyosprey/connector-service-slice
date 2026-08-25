from ..domain.invoice import Invoice
from .base import InvoiceBatch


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
        return InvoiceBatch(
            invoices=self._invoices[start:end],
            next_cursor=str(end),
            has_more=end < len(self._invoices),
        )


