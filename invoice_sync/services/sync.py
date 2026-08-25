import random
import time

from pydantic import BaseModel, ConfigDict

from ..connectors import SourceConnector, TargetConnector
from ..domain.errors import RetryableSyncError
from ..repositories.sync_state import SQLiteStateStore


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
            batch.next_cursor,
        )
        if not batch.has_more:
            break
        cursor = batch.next_cursor

    return SyncResult(exported_count=exported_count, skipped_count=skipped_count)


def _export_with_retry(target: TargetConnector, invoice, idempotency_key: str):
    """Retry temporary export failures a few times so transient outages do not corrupt state."""
    last_error: RetryableSyncError | None = None
    for attempt in range(1, 4):
        try:
            return target.export_invoice(invoice, idempotency_key)
        except RetryableSyncError as error:
            last_error = error
            if attempt < 3:
                delay = calculate_retry_delay(
                    attempt_index=attempt,
                    base_delay_seconds=0.2,
                    jitter_ratio=0.2,
                    random_value=random.random(),
                )
                time.sleep(delay)

    if last_error is not None:
        raise last_error
    raise RetryableSyncError("export failed without a retryable error")


def calculate_retry_delay(
    *,
    attempt_index: int,
    base_delay_seconds: float,
    jitter_ratio: float,
    random_value: float,
) -> float:
    """Compute exponential jittered backoff so concurrent retries spread out instead of stampeding."""
    backoff = base_delay_seconds * (2 ** (attempt_index - 1))
    jitter_multiplier = 1 + max(0.0, jitter_ratio) * max(0.0, min(1.0, random_value))
    return backoff * jitter_multiplier
