import pytest

from invoice_sync.domain.errors import (
    IdempotencyKeyMismatchError,
    InvalidLedgerTransitionError,
    LedgerValidationError,
)
from invoice_sync.services.ledger import LedgerService
from invoice_sync.repositories.sync_state import SQLiteStateStore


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


def test_ledger_claim_existing_row_returns_stable_ledger_id(tmp_path):
    """Prove claim returns the same durable row identity even after state changes."""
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
    ledger.mark_exported(first, target_record_id="target_1")

    claimed_again = ledger.claim(
        "tenant_a",
        "source_a",
        "inv_1",
        "target_a",
        "v1",
        idempotency_key="tenant_a:source_a:inv_1:v1",
    )

    assert claimed_again.ledger_id == first.ledger_id
    assert claimed_again.state == "exported"


def test_ledger_claim_rejects_idempotency_key_mismatch(tmp_path):
    """Prove semantic-key reuse with a different idempotency key fails loudly."""
    store = _store(tmp_path)
    ledger = LedgerService(store)
    ledger.claim(
        "tenant_a",
        "source_a",
        "inv_1",
        "target_a",
        "v1",
        idempotency_key="tenant_a:source_a:inv_1:v1",
    )

    with pytest.raises(IdempotencyKeyMismatchError):
        ledger.claim(
            "tenant_a",
            "source_a",
            "inv_1",
            "target_a",
            "v1",
            idempotency_key="tenant_a:source_a:inv_1:v2",
        )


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


def test_ledger_disallows_transitions_from_terminal_states(tmp_path):
    """Prove terminal states block illegal transitions that would violate replay invariants."""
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
    exported = ledger.mark_exported(row, target_record_id="target_1")

    with pytest.raises(InvalidLedgerTransitionError):
        ledger.mark_retryable(exported, reason="should not retry exported invoice")

    failed = ledger.claim(
        "tenant_a",
        "source_a",
        "inv_2",
        "target_a",
        "v1",
        idempotency_key="tenant_a:source_a:inv_2:v1",
    )
    failed = ledger.mark_permanent_failure(failed, reason="invalid payload")

    with pytest.raises(InvalidLedgerTransitionError):
        ledger.mark_exported(failed, target_record_id="target_2")


def test_ledger_allows_idempotent_terminal_noop_for_exported(tmp_path):
    """Prove terminal exported rows allow exact idempotent replays without mutating audit fields."""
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
    exported = ledger.mark_exported(row, target_record_id="target_1")

    replayed = ledger.mark_exported(exported, target_record_id="target_1")

    assert replayed.state == "exported"
    assert replayed.target_record_id == "target_1"
    assert replayed.reason is None


def test_ledger_rejects_terminal_exported_payload_changes(tmp_path):
    """Prove exported rows reject replay attempts that change terminal payload data."""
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
    exported = ledger.mark_exported(row, target_record_id="target_1")

    with pytest.raises(InvalidLedgerTransitionError):
        ledger.mark_exported(exported, target_record_id="target_2")


def test_ledger_rejects_terminal_permanent_failure_reason_overwrite(tmp_path):
    """Prove permanent-failure rows are immutable and reject reason overwrites."""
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
    failed = ledger.mark_permanent_failure(row, reason="invalid payload")

    with pytest.raises(InvalidLedgerTransitionError):
        ledger.mark_permanent_failure(failed, reason="different reason")


def test_ledger_validates_transition_inputs(tmp_path):
    """Prove state transitions reject blank target ids and failure reasons."""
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

    with pytest.raises(LedgerValidationError):
        ledger.mark_exported(row, target_record_id=" ")

    with pytest.raises(LedgerValidationError):
        ledger.mark_retryable(row, reason="")

    with pytest.raises(LedgerValidationError):
        ledger.mark_permanent_failure(row, reason="   ")

    with pytest.raises(LedgerValidationError):
        ledger.mark_verification_needed(row, reason="")
