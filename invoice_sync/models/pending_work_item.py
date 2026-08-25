from pydantic import BaseModel, ConfigDict


class PendingWorkItem(BaseModel):
    """Represent queued work snapshots so callers can inspect scheduling outcomes without ORM coupling."""

    model_config = ConfigDict(frozen=True)

    tenant_id: str
    source_system: str
    target_system: str
    work_item_id: str
    status: str
