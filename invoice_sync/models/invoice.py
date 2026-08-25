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
