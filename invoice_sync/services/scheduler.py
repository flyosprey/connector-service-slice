from uuid import uuid4

from pydantic import BaseModel, ConfigDict
from sqlalchemy import Select, select
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import Session

from ..connectors import SourceConnector
from ..repositories.sync_state import (
    IntegrationBindingRow,
    SQLiteStateStore,
    TenantRow,
    WorkItemRow,
)


class PendingWorkItem(BaseModel):
    """Represent queued work snapshots so callers can inspect scheduling outcomes without ORM coupling."""

    model_config = ConfigDict(frozen=True)

    tenant_id: str
    source_system: str
    target_system: str
    work_item_id: str
    status: str


class SchedulerService:
    """Plan tenant-scoped work items so workers can process each active binding independently."""

    def __init__(
        self,
        store: SQLiteStateStore,
        *,
        sources: dict[str, SourceConnector] | None = None,
    ):
        """Bind scheduler to persistent state so planned work survives process restarts."""
        self.store = store
        self.sources = dict(sources or {})

    def plan_once(self) -> int:
        """Enqueue one pending work item per active tenant binding to drive bounded worker pages."""
        enqueued = 0
        with Session(self.store.engine) as session:
            for binding in session.execute(self._active_binding_query()).scalars().all():
                existing_active = session.execute(
                    select(WorkItemRow.work_item_id).where(
                        WorkItemRow.tenant_id == binding.tenant_id,
                        WorkItemRow.source_system == binding.source_system,
                        WorkItemRow.target_system == binding.target_system,
                        WorkItemRow.status.in_(("pending", "in_progress")),
                    )
                ).first()
                if existing_active is not None:
                    continue
                if self._is_binding_source_exhausted(session, binding):
                    continue
                try:
                    with session.begin_nested():
                        work_item_id = uuid4().hex
                        session.add(
                            WorkItemRow(
                                tenant_id=binding.tenant_id,
                                source_system=binding.source_system,
                                target_system=binding.target_system,
                                work_item_id=work_item_id,
                                status="pending",
                            )
                        )
                        self.store.create_run(
                            binding.tenant_id,
                            binding.source_system,
                            binding.target_system,
                            work_item_id,
                            status="pending",
                            session=session,
                        )
                        session.flush()
                except IntegrityError as error:
                    if self._is_active_dedupe_conflict(error):
                        continue
                    raise
                enqueued += 1
            session.commit()
        return enqueued

    def _is_binding_source_exhausted(self, session: Session, binding: IntegrationBindingRow) -> bool:
        """Return whether the binding's checkpoint durably records its source as exhausted.

        This reads only the persisted checkpoint state and never calls any SourceConnector
        method: a SourceConnector does not promise that repeated cursor reads are side-effect
        free or idempotent, so probing it merely to decide whether to plan work is unsafe.
        Bindings whose source_system was never registered in this scheduler's source registry
        (including when no registry was supplied at all) keep the original always-eligible
        behavior, preserving existing no-argument scheduler callers (unit tests, the demo
        lifecycle) unchanged. Discovering that a checkpoint has no row at all is treated as
        "never scheduled yet" and is always eligible, distinct from a checkpoint that recorded a
        completed, exhausted scan.
        """
        if binding.source_system not in self.sources:
            return False
        checkpoint_state = self.store.get_checkpoint_state(
            binding.tenant_id,
            binding.source_system,
            binding.target_system,
            session=session,
        )
        if checkpoint_state is None:
            return False
        return checkpoint_state.is_source_exhausted

    @staticmethod
    def _is_active_dedupe_conflict(error: IntegrityError) -> bool:
        """Return true when DB rejected duplicate active work for the same tenant binding."""
        message = str(error.orig)
        return "uq_work_items_active_binding" in message or (
            "UNIQUE constraint failed: work_items.tenant_id, work_items.source_system, work_items.target_system"
            in message
        )

    def list_pending_items(self) -> list[PendingWorkItem]:
        """Return pending queue entries so tests and operators can verify scheduler output deterministically."""
        with Session(self.store.engine) as session:
            rows = session.execute(
                select(WorkItemRow)
                .where(WorkItemRow.status == "pending")
                .order_by(WorkItemRow.tenant_id, WorkItemRow.source_system, WorkItemRow.target_system, WorkItemRow.work_item_id)
            ).scalars().all()
            return [
                PendingWorkItem(
                    tenant_id=row.tenant_id,
                    source_system=row.source_system,
                    target_system=row.target_system,
                    work_item_id=row.work_item_id,
                    status=row.status,
                )
                for row in rows
            ]

    def _active_binding_query(self) -> Select[IntegrationBindingRow]:
        """Select active bindings joined to active tenants, ordered deterministically for stable planning."""
        return (
            select(IntegrationBindingRow)
            .join(TenantRow, TenantRow.id == IntegrationBindingRow.tenant_id)
            .where(TenantRow.is_active.is_(True), IntegrationBindingRow.is_active.is_(True))
            .order_by(
                IntegrationBindingRow.tenant_id,
                IntegrationBindingRow.source_system,
                IntegrationBindingRow.target_system,
            )
        )
