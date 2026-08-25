from pydantic import BaseModel, ConfigDict

from .invoice import Invoice


class ExportedInvoice(BaseModel):
    """Describe a target export result so the fake connector can mirror a real target response."""

    model_config = ConfigDict(frozen=True)

    target_id: str
    idempotency_key: str
    invoice: Invoice
