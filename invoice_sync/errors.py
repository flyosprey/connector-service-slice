class SyncError(Exception):
    """Base sync failure so callers can handle orchestration errors consistently."""


class RetryableSyncError(SyncError):
    """Signal a temporary failure so the sync engine can retry without losing state."""


class RateLimitSyncError(RetryableSyncError):
    """Signal a rate-limit response so callers can honor Retry-After before retrying."""

    def __init__(
        self,
        message: str,
        *,
        status_code: int = 429,
        retry_after: str | None = None,
    ):
        """Store the HTTP semantics on the error so retry logic can prefer the server's delay."""
        super().__init__(message)
        self.status_code = status_code
        self.retry_after = retry_after


class PermanentSyncError(SyncError):
    """Signal a non-retryable failure so the sync engine can stop immediately."""


class VerificationNeededSyncError(SyncError):
    """Signal an ambiguous outcome so operators can verify remote state before replay."""


class LedgerError(SyncError):
    """Base ledger failure so callers can distinguish state-machine violations from transport errors."""


class IdempotencyKeyMismatchError(LedgerError):
    """Signal semantic-key reuse with a different idempotency key so callers can fail loudly."""


class InvalidLedgerTransitionError(LedgerError):
    """Signal an illegal state transition so terminal-state invariants cannot be bypassed silently."""


class LedgerValidationError(LedgerError):
    """Signal invalid transition inputs so persistence cannot store ambiguous or unusable data."""
