from datetime import datetime, timezone
from email.utils import parsedate_to_datetime
import math
import random
import time

from pydantic import BaseModel, ConfigDict

from ..connectors import SourceConnector, TargetConnector
from ..domain.errors import RateLimitSyncError, RetryableSyncError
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
                delay = retry_delay_for_error(
                    error,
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


def parse_retry_after(value: str | None, *, now: datetime | None = None) -> float | None:
    """Parse a Retry-After header so the retry layer can respect server-directed delays."""
    if value is None:
        return None

    text = value.strip()
    if not text:
        return None

    try:
        seconds = float(text)
    except ValueError:
        seconds = None
    else:
        if math.isfinite(seconds) and seconds >= 0:
            return seconds
        return None

    try:
        retry_at = parsedate_to_datetime(text)
    except (TypeError, ValueError):
        return None

    if retry_at.tzinfo is None:
        retry_at = retry_at.replace(tzinfo=timezone.utc)
    else:
        retry_at = retry_at.astimezone(timezone.utc)

    current = now or datetime.now(timezone.utc)
    if current.tzinfo is None:
        current = current.replace(tzinfo=timezone.utc)
    else:
        current = current.astimezone(timezone.utc)

    delay = (retry_at - current).total_seconds()
    if delay <= 0:
        return None
    return delay


def retry_delay_for_error(
    error: RetryableSyncError,
    *,
    attempt_index: int,
    base_delay_seconds: float,
    jitter_ratio: float,
    random_value: float,
    now: datetime | None = None,
) -> float:
    """Choose the next retry delay so rate limits can override generic backoff when the server helps."""
    if isinstance(error, RateLimitSyncError):
        retry_after = parse_retry_after(error.retry_after, now=now)
        if retry_after is not None:
            return retry_after

    return calculate_retry_delay(
        attempt_index=attempt_index,
        base_delay_seconds=base_delay_seconds,
        jitter_ratio=jitter_ratio,
        random_value=random_value,
    )
