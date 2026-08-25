from dataclasses import dataclass

from sqlalchemy.orm import Session

from .storage import IdempotencyLedgerRow, SQLiteStateStore


@dataclass(frozen=True)
class LedgerEntry:
    """Represent a ledger record snapshot so callers can transition states without session coupling."""

    tenant_id: str
    source_system: str
    source_invoice_id: str
    target_system: str
    semantic_version: str
    state: str
    idempotency_key: str
    target_record_id: str | None
    reason: str | None

    @property
    def ledger_id(self) -> tuple[str, str, str, str, str]:
        """Expose the tenant-safe composite key so callers can compare claims deterministically."""
        return (
            self.tenant_id,
            self.source_system,
            self.source_invoice_id,
            self.target_system,
            self.semantic_version,
        )


class LedgerService:
    """Own idempotency transitions in one place so exactly-once export rules stay consistent."""

    def __init__(self, store: SQLiteStateStore):
        """Bind the state machine to a durable store so transitions survive process restarts."""
        self.store = store

    def claim(
        self,
        tenant_id: str,
        source_system: str,
        source_invoice_id: str,
        target_system: str,
        semantic_version: str,
        idempotency_key: str,
    ) -> LedgerEntry:
        """Create or fetch the tenant-scoped claim row so one semantic export key is processed once."""
        key = (tenant_id, source_system, source_invoice_id, target_system, semantic_version)
        with Session(self.store.engine) as session:
            row = session.get(IdempotencyLedgerRow, key)
            if row is None:
                row = IdempotencyLedgerRow(
                    tenant_id=tenant_id,
                    source_system=source_system,
                    source_invoice_id=source_invoice_id,
                    target_system=target_system,
                    semantic_version=semantic_version,
                    state="claimed",
                    idempotency_key=idempotency_key,
                    target_record_id=None,
                    reason=None,
                )
                session.add(row)
                session.commit()
            return self._to_entry(row)

    def mark_exported(self, ledger_row: LedgerEntry | IdempotencyLedgerRow, target_record_id: str) -> LedgerEntry:
        """Move a claim to exported so replay can short-circuit using the persisted target record id."""
        return self._set_state(ledger_row, state="exported", target_record_id=target_record_id, reason=None)

    def mark_retryable(self, ledger_row: LedgerEntry | IdempotencyLedgerRow, reason: str) -> LedgerEntry:
        """Mark a claim as retryable so workers can attempt export again without losing failure context."""
        return self._set_state(ledger_row, state="retryable", target_record_id=None, reason=reason)

    def mark_permanent_failure(self, ledger_row: LedgerEntry | IdempotencyLedgerRow, reason: str) -> LedgerEntry:
        """Mark a claim as permanently failed so orchestration can stop retrying this invoice."""
        return self._set_state(ledger_row, state="permanent_failure", target_record_id=None, reason=reason)

    def mark_verification_needed(self, ledger_row: LedgerEntry | IdempotencyLedgerRow, reason: str) -> LedgerEntry:
        """Mark a claim as verification-needed when remote outcome is ambiguous and requires operator review."""
        return self._set_state(ledger_row, state="verification_needed", target_record_id=None, reason=reason)

    def _set_state(
        self,
        ledger_row: LedgerEntry | IdempotencyLedgerRow,
        *,
        state: str,
        target_record_id: str | None,
        reason: str | None,
    ) -> LedgerEntry:
        """Persist a state transition by composite key so tenant-safe idempotency boundaries remain intact."""
        key = self._ledger_key(ledger_row)
        with Session(self.store.engine) as session:
            row = session.get(IdempotencyLedgerRow, key)
            if row is None:
                raise ValueError("Ledger row does not exist for provided key")

            row.state = state
            row.target_record_id = target_record_id
            row.reason = reason
            session.commit()
            return self._to_entry(row)

    def _ledger_key(
        self, ledger_row: LedgerEntry | IdempotencyLedgerRow
    ) -> tuple[str, str, str, str, str]:
        """Read the composite key from either ORM or snapshot objects so transition APIs stay ergonomic."""
        return (
            ledger_row.tenant_id,
            ledger_row.source_system,
            ledger_row.source_invoice_id,
            ledger_row.target_system,
            ledger_row.semantic_version,
        )

    def _to_entry(self, row: IdempotencyLedgerRow) -> LedgerEntry:
        """Convert ORM rows to immutable snapshots so callers cannot mutate persisted state accidentally."""
        return LedgerEntry(
            tenant_id=row.tenant_id,
            source_system=row.source_system,
            source_invoice_id=row.source_invoice_id,
            target_system=row.target_system,
            semantic_version=row.semantic_version,
            state=row.state,
            idempotency_key=row.idempotency_key,
            target_record_id=row.target_record_id,
            reason=row.reason,
        )
