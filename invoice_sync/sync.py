from pydantic import BaseModel, ConfigDict

from .connectors import SourceConnector, TargetConnector
from .errors import RetryableSyncError
from .storage import SQLiteStateStore


class SyncResult(BaseModel):
    """Summarize a tenant sync so callers can inspect what changed without reading storage."""

    model_config = ConfigDict(frozen=True)

    exported_count: int
    skipped_count: int


def sync_tenant(
    tenant_id: str,
    source: SourceConnector,
    target: TargetConnector,
    store: SQLiteStateStore,
    source_system: str,
    target_system: str,
) -> SyncResult:
    """Synchronize one tenant safely by checkpointing after each successful page."""
    cursor = store.get_checkpoint(tenant_id, source_system, target_system)
    exported_count = 0
    skipped_count = 0

    while True:
        batch = source.fetch_invoices(cursor)

        for invoice in batch.invoices:
            if store.get_mapping(tenant_id, source_system, invoice.source_id, target_system) is not None:
                skipped_count += 1
                continue

            idempotency_key = f"{tenant_id}:{source_system}:{invoice.source_id}"
            exported = _export_with_retry(target, invoice, idempotency_key)
            store.record_mapping(
                tenant_id=tenant_id,
                source_system=source_system,
                source_id=invoice.source_id,
                target_system=target_system,
                target_id=exported.target_id,
                idempotency_key=exported.idempotency_key,
            )
            exported_count += 1

        store.save_checkpoint(
            tenant_id,
            source_system,
            target_system,
            _next_cursor(cursor, batch.next_cursor, len(batch.invoices)),
        )
        if batch.next_cursor is None:
            break
        cursor = batch.next_cursor

    return SyncResult(exported_count=exported_count, skipped_count=skipped_count)


def _export_with_retry(target: TargetConnector, invoice, idempotency_key: str):
    """Retry temporary export failures a few times so transient outages do not corrupt state."""
    last_error: RetryableSyncError | None = None
    for _ in range(3):
        try:
            return target.export_invoice(invoice, idempotency_key)
        except RetryableSyncError as error:
            last_error = error

    if last_error is not None:
        raise last_error
    raise RetryableSyncError("export failed without a retryable error")


def _next_cursor(current_cursor: str | None, batch_cursor: str | None, batch_size: int) -> str | None:
    """Advance the checkpoint so replay starts after the processed page."""
    if batch_cursor is not None:
        return batch_cursor
    current_index = int(current_cursor or 0)
    return str(current_index + batch_size)
