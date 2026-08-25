from pydantic import BaseModel, ConfigDict


class LedgerEntry(BaseModel):
    """Represent a ledger record snapshot so callers can transition states without session coupling."""

    model_config = ConfigDict(frozen=True)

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
