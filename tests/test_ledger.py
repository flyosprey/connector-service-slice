from invoice_sync.ledger import LedgerService
from invoice_sync.storage import SQLiteStateStore


def _store(tmp_path):
    """Build an isolated SQLite store so ledger tests can verify durable transitions safely."""
    store = SQLiteStateStore(tmp_path / "ledger.db")
    store.initialize()
    return store


def test_ledger_claim_is_unique_per_semantic_key(tmp_path):
    """Prove claims are idempotent for the full tenant-safe semantic key."""
    store = _store(tmp_path)
    ledger = LedgerService(store)

    first = ledger.claim(
        "tenant_a",
        "source_a",
        "inv_1",
        "target_a",
        "v1",
        idempotency_key="tenant_a:source_a:inv_1:v1",
    )
    second = ledger.claim(
        "tenant_a",
        "source_a",
        "inv_1",
        "target_a",
        "v1",
        idempotency_key="tenant_a:source_a:inv_1:v1",
    )

    assert first.state == "claimed"
    assert second.state == "claimed"
    assert first.ledger_id == second.ledger_id


def test_ledger_claim_allows_different_tenants_for_same_invoice(tmp_path):
    """Prove tenant-safe composite keys prevent cross-tenant claim collisions."""
    store = _store(tmp_path)
    ledger = LedgerService(store)

    first = ledger.claim(
        "tenant_a",
        "source_a",
        "inv_1",
        "target_a",
        "v1",
        idempotency_key="tenant_a:source_a:inv_1:v1",
    )
    second = ledger.claim(
        "tenant_b",
        "source_a",
        "inv_1",
        "target_a",
        "v1",
        idempotency_key="tenant_b:source_a:inv_1:v1",
    )

    assert first.ledger_id != second.ledger_id


def test_ledger_mark_exported_sets_terminal_export_fields(tmp_path):
    """Prove exported transitions persist target identifiers for replay-safe traceability."""
    store = _store(tmp_path)
    ledger = LedgerService(store)
    row = ledger.claim(
        "tenant_a",
        "source_a",
        "inv_1",
        "target_a",
        "v1",
        idempotency_key="tenant_a:source_a:inv_1:v1",
    )

    updated = ledger.mark_exported(row, target_record_id="target_1")

    assert updated.state == "exported"
    assert updated.target_record_id == "target_1"
    assert updated.reason is None


def test_ledger_mark_retryable_and_permanent_failure_persist_reasons(tmp_path):
    """Prove failure transitions keep operator-visible reasons for retry and stop decisions."""
    store = _store(tmp_path)
    ledger = LedgerService(store)
    row = ledger.claim(
        "tenant_a",
        "source_a",
        "inv_1",
        "target_a",
        "v1",
        idempotency_key="tenant_a:source_a:inv_1:v1",
    )

    retryable = ledger.mark_retryable(row, reason="temporary timeout")
    permanent = ledger.mark_permanent_failure(row, reason="invalid currency")

    assert retryable.state == "retryable"
    assert retryable.reason == "temporary timeout"
    assert permanent.state == "permanent_failure"
    assert permanent.reason == "invalid currency"


def test_ledger_mark_verification_needed_sets_ambiguous_state(tmp_path):
    """Prove ambiguous export outcomes become verification-needed for manual reconciliation."""
    store = _store(tmp_path)
    ledger = LedgerService(store)
    row = ledger.claim(
        "tenant_a",
        "source_a",
        "inv_1",
        "target_a",
        "v1",
        idempotency_key="tenant_a:source_a:inv_1:v1",
    )

    updated = ledger.mark_verification_needed(row, reason="timeout after remote commit")

    assert updated.state == "verification_needed"
    assert updated.reason == "timeout after remote commit"
