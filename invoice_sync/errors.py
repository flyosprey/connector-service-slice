class SyncError(Exception):
    """Base sync failure so callers can handle orchestration errors consistently."""


class RetryableSyncError(SyncError):
    """Signal a temporary failure so the sync engine can retry without losing state."""


class PermanentSyncError(SyncError):
    """Signal a non-retryable failure so the sync engine can stop immediately."""


class VerificationNeededSyncError(SyncError):
    """Signal an ambiguous outcome so operators can verify remote state before replay."""
