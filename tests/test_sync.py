from datetime import datetime, timezone

import pytest

from invoice_sync.connectors import FakeTargetConnector, FixtureSourceConnector
from invoice_sync.domain import Invoice
from invoice_sync.domain.errors import RateLimitSyncError, RetryableSyncError
from invoice_sync.repositories.sync_state import SQLiteStateStore
import invoice_sync.services.sync as sync_service
from invoice_sync.services.sync import (
    calculate_retry_delay,
    parse_retry_after,
    retry_delay_for_error,
    sync_tenant,
)


def _invoice(source_id: str) -> Invoice:
    """Build a normalized invoice fixture so sync tests stay focused on orchestration."""
    return Invoice(
        tenant_id="tenant_a",
        source_system="source_a",
        source_id=source_id,
        number=f"INV-{source_id}",
        customer_ref="cust_1",
        currency="EUR",
        status="open",
        total_amount=100,
    )


class FlakyTargetConnector(FakeTargetConnector):
    """Fail once so the sync test can prove retry handling without needing a real network outage."""

    def __init__(self):
        super().__init__()
        self.calls = 0

    def export_invoice(self, invoice: Invoice, idempotency_key: str):
        """Raise a retryable error on the first attempt so the orchestration layer must retry safely."""
        self.calls += 1
        if self.calls == 1:
            raise RetryableSyncError("temporary target outage")
        return super().export_invoice(invoice, idempotency_key)


class RateLimitedTargetConnector(FakeTargetConnector):
    """Fail once with a rate-limit hint so the sync loop can prove server delays take priority."""

    def __init__(self, retry_after: str):
        """Store the server hint so the first export can surface it to the retry logic."""
        super().__init__()
        self.calls = 0
        self.retry_after = retry_after

    def export_invoice(self, invoice: Invoice, idempotency_key: str):
        """Raise a rate-limit error on the first attempt so the caller must honor Retry-After."""
        self.calls += 1
        if self.calls == 1:
            raise RateLimitSyncError("rate limited", retry_after=self.retry_after)
        return super().export_invoice(invoice, idempotency_key)


def test_parse_retry_after_seconds():
    """Prove second-based Retry-After values are parsed directly because servers may return relative delays."""
    now = datetime(2026, 1, 1, 12, 0, tzinfo=timezone.utc)

    assert parse_retry_after("3.5", now=now) == 3.5


def test_parse_retry_after_http_date():
    """Prove HTTP-date Retry-After values become seconds because servers may return an absolute resume time."""
    now = datetime(2026, 1, 1, 12, 0, tzinfo=timezone.utc)

    assert parse_retry_after("Thu, 01 Jan 2026 12:00:05 GMT", now=now) == 5.0


def test_parse_retry_after_missing_value_returns_none():
    """Prove missing Retry-After headers are ignored because the sync loop must fall back safely."""
    assert parse_retry_after(None) is None


@pytest.mark.parametrize("value", ["", "abc", "-1", "Wed, 01 Jan 2020 00:00:00 GMT"])
def test_parse_retry_after_invalid_or_expired_values_return_none(value):
    """Prove malformed and stale Retry-After values are ignored because the sync loop must fall back safely."""
    now = datetime(2026, 1, 1, 12, 0, tzinfo=timezone.utc)

    assert parse_retry_after(value, now=now) is None


def test_retry_delay_for_error_prefers_valid_rate_limit_retry_after():
    """Prove a valid server hint overrides client backoff because the remote service already chose the delay."""
    now = datetime(2026, 1, 1, 12, 0, tzinfo=timezone.utc)
    error = RateLimitSyncError("rate limited", retry_after="7")

    assert (
        retry_delay_for_error(
            error,
            attempt_index=2,
            base_delay_seconds=0.2,
            jitter_ratio=0.2,
            random_value=0.9,
            now=now,
        )
        == 7.0
    )


def test_retry_delay_for_error_falls_back_when_retry_after_is_invalid():
    """Prove invalid rate-limit hints reuse client backoff because a broken header is worse than no header."""
    now = datetime(2026, 1, 1, 12, 0, tzinfo=timezone.utc)
    error = RateLimitSyncError("rate limited", retry_after="not-a-delay")

    assert retry_delay_for_error(
        error,
        attempt_index=2,
        base_delay_seconds=0.2,
        jitter_ratio=0.2,
        random_value=0.9,
        now=now,
    ) == calculate_retry_delay(
        attempt_index=2,
        base_delay_seconds=0.2,
        jitter_ratio=0.2,
        random_value=0.9,
    )


def test_export_with_retry_succeeds_after_rate_limit_hint(monkeypatch):
    """Prove the export loop honors Retry-After once and then resumes because rate limits are temporary."""
    sleeps: list[float] = []

    def fake_sleep(delay: float) -> None:
        """Capture delays instead of waiting so the test stays deterministic and fast."""
        sleeps.append(delay)

    monkeypatch.setattr(sync_service.time, "sleep", fake_sleep)

    target = RateLimitedTargetConnector("5")
    invoice = _invoice("1")

    exported = sync_service._export_with_retry(
        target,
        invoice,
        "tenant_a:source_a:1",
    )

    assert exported.target_id == "target_1"
    assert target.calls == 2
    assert sleeps == [5.0]


def test_sync_tenant_retries_retryable_failure_and_advances_checkpoint(tmp_path):
    """Prove retryable target failures recover because the sync loop must resume without duplicating data."""
    store = SQLiteStateStore(tmp_path / "sync.db")
    store.initialize()
    source = FixtureSourceConnector(
        [
            _invoice("1"),
            _invoice("2"),
        ],
        batch_size=10,
    )
    target = FlakyTargetConnector()

    result = sync_tenant(
        "tenant_a",
        source,
        target,
        store,
        source_system="source_a",
        target_system="target_a",
    )

    assert result.exported_count == 2
    assert result.skipped_count == 0
    assert target.calls == 3
    assert store.get_checkpoint("tenant_a", "source_a", "target_a") == "2"
    assert store.get_mapping("tenant_a", "source_a", "1", "target_a") == {
        "target_id": "target_1",
        "idempotency_key": "tenant_a:source_a:1",
    }


def test_sync_tenant_skips_previously_exported_invoice(tmp_path):
    """Prove replay skips mapped invoices because the sync engine must stay idempotent."""
    store = SQLiteStateStore(tmp_path / "sync.db")
    store.initialize()
    source = FixtureSourceConnector([_invoice("1")], batch_size=10)
    target = FakeTargetConnector()

    first = sync_tenant(
        "tenant_a",
        source,
        target,
        store,
        source_system="source_a",
        target_system="target_a",
    )
    store.save_checkpoint("tenant_a", "source_a", "target_a", "0")
    second = sync_tenant(
        "tenant_a",
        source,
        target,
        store,
        source_system="source_a",
        target_system="target_a",
    )

    assert first.exported_count == 1
    assert first.skipped_count == 0
    assert second.exported_count == 0
    assert second.skipped_count == 1
