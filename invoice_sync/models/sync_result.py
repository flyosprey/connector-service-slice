from pydantic import BaseModel, ConfigDict


class SyncResult(BaseModel):
    """Summarize a tenant sync so callers can inspect what changed without reading storage."""

    model_config = ConfigDict(frozen=True)

    exported_count: int
    skipped_count: int
