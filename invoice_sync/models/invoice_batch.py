from pydantic import BaseModel, ConfigDict

from .invoice import Invoice


class InvoiceBatch(BaseModel):
    """Carry a source page of invoices plus the next cursor so pagination stays explicit."""

    model_config = ConfigDict(frozen=True)

    invoices: list[Invoice]
    next_cursor: str | None
    has_more: bool
