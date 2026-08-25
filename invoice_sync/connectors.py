from __future__ import annotations

from typing import Protocol

from pydantic import BaseModel, ConfigDict

from .domain import Invoice


class InvoiceBatch(BaseModel):
    model_config = ConfigDict(frozen=True)

    invoices: list[Invoice]
    next_cursor: str | None


class ExportedInvoice(BaseModel):
    model_config = ConfigDict(frozen=True)

    target_id: str
    idempotency_key: str
    invoice: Invoice


class SourceConnector(Protocol):
    def fetch_invoices(self, cursor: str | None = None) -> InvoiceBatch: ...


class TargetConnector(Protocol):
    def export_invoice(self, invoice: Invoice, idempotency_key: str) -> ExportedInvoice: ...


class FixtureSourceConnector:
    def __init__(self, invoices: list[Invoice], batch_size: int = 100):
        self._invoices = list(invoices)
        self._batch_size = batch_size

    def fetch_invoices(self, cursor: str | None = None) -> InvoiceBatch:
        start = int(cursor or 0)
        end = min(start + self._batch_size, len(self._invoices))
        next_cursor = None if end >= len(self._invoices) else str(end)
        return InvoiceBatch(invoices=self._invoices[start:end], next_cursor=next_cursor)


class FakeTargetConnector:
    def __init__(self):
        self._exports: dict[str, ExportedInvoice] = {}
        self._next_target_id = 1

    def export_invoice(self, invoice: Invoice, idempotency_key: str) -> ExportedInvoice:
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
