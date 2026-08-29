import logging
import random
import time
from uuid import uuid4

from sqlalchemy import select, update
from sqlalchemy.orm import Session

from ..connectors import SourceConnector, TargetConnector
from ..errors import PermanentSyncError, RetryableSyncError, VerificationNeededSyncError
from .ledger import LedgerEntry, LedgerService
from .sync import retry_delay_for_error
from .telemetry import MetricsSink
from ..repositories.sync_state import IntegrationBindingRow, SQLiteStateStore, TenantRow, WorkItemRow


class WorkerService:
    """Consume queued tenant work so retries, ledger transitions, and checkpoints stay consistent."""

    def __init__(
        self,
        store: SQLiteStateStore,
        *,
        sources: dict[str, SourceConnector],
        targets: dict[str, TargetConnector],
        ledger: LedgerService | None = None,
        semantic_version: str = "v1",
        max_attempts: int = 3,
        base_backoff_seconds: float = 0.2,
        jitter_ratio: float = 0.2,
        sleep_fn=time.sleep,
        random_fn=random.random,
        metrics: MetricsSink | None = None,
        logger: logging.Logger | None = None,
    ):
        """Inject dependencies so worker behavior is deterministic in tests and robust in production."""
        self.store = store
        self.sources = dict(sources)
        self.targets = dict(targets)
        self.ledger = ledger or LedgerService(store)
        self.semantic_version = semantic_version
        self.max_attempts = max_attempts
        self.base_backoff_seconds = base_backoff_seconds
        self.jitter_ratio = jitter_ratio
        self.sleep_fn = sleep_fn
        self.random_fn = random_fn
        self.metrics = metrics or MetricsSink()
        self.logger = logger or logging.getLogger(__name__)

    def process_next(self) -> bool:
        """Claim and process one work item so workers make incremental, resumable queue progress."""
        work_item = self._claim_next_item()
        if work_item is None:
            return False
        self._process_item(work_item)
        return True

    def _claim_next_item(self) -> WorkItemRow | None:
        """Claim the oldest pending row so workers avoid processing the same tenant page simultaneously."""
        with Session(self.store.engine) as session:
            while True:
                row = session.execute(
                    select(WorkItemRow)
                    .where(WorkItemRow.status == "pending")
                    .order_by(
                        WorkItemRow.tenant_id,
                        WorkItemRow.source_system,
                        WorkItemRow.target_system,
                        WorkItemRow.work_item_id,
                    )
                ).scalars().first()
                if row is None:
                    return None

                if not self._try_claim_pending_item(session, row):
                    session.rollback()
                    continue

                session.commit()
                claimed = session.get(
                    WorkItemRow,
                    (row.tenant_id, row.source_system, row.target_system, row.work_item_id),
                )
                return claimed

    def _try_claim_pending_item(self, session: Session, row: WorkItemRow) -> bool:
        """Atomically flip pending rows to in-progress so concurrent workers cannot both claim one item."""
        updated = session.execute(
            update(WorkItemRow)
            .where(
                WorkItemRow.tenant_id == row.tenant_id,
                WorkItemRow.source_system == row.source_system,
                WorkItemRow.target_system == row.target_system,
                WorkItemRow.work_item_id == row.work_item_id,
                WorkItemRow.status == "pending",
            )
            .values(status="in_progress")
        )
        return updated.rowcount == 1

    def _process_item(self, work_item: WorkItemRow) -> None:
        """Process exactly one source page and checkpoint (with its exhaustion marker) only when every invoice reached a terminal outcome."""
        source = self.sources[work_item.source_system]
        target = self.targets[work_item.target_system]
        run_id = work_item.work_item_id

        self.store.update_run_status(
            work_item.tenant_id,
            work_item.source_system,
            work_item.target_system,
            run_id,
            "in_progress",
        )

        cursor = self.store.get_checkpoint(work_item.tenant_id, work_item.source_system, work_item.target_system)
        page = source.fetch_invoices(cursor)

        terminalized = True
        for invoice in page.invoices:
            if invoice.tenant_id != work_item.tenant_id:
                entry = self.ledger.claim(
                    work_item.tenant_id,
                    work_item.source_system,
                    invoice.source_id,
                    work_item.target_system,
                    self.semantic_version,
                    idempotency_key=self._idempotency_key(work_item.tenant_id, work_item.source_system, invoice.source_id),
                )
                if entry.state == "claimed":
                    self._emit_transition(entry, transition="claimed", run_id=run_id)
                reason = "tenant scope mismatch between work item and source invoice"
                self.ledger.mark_permanent_failure(
                    entry,
                    reason=reason,
                )
                self._emit_transition(entry, transition="final_failed", reason=reason, run_id=run_id)
                continue

            if invoice.source_system != work_item.source_system:
                entry = self.ledger.claim(
                    work_item.tenant_id,
                    work_item.source_system,
                    invoice.source_id,
                    work_item.target_system,
                    self.semantic_version,
                    idempotency_key=self._idempotency_key(work_item.tenant_id, work_item.source_system, invoice.source_id),
                )
                if entry.state == "claimed":
                    self._emit_transition(entry, transition="claimed", run_id=run_id)
                reason = "source scope mismatch between work item and source invoice"
                self.ledger.mark_permanent_failure(
                    entry,
                    reason=reason,
                )
                self._emit_transition(entry, transition="final_failed", reason=reason, run_id=run_id)
                continue

            idempotency_key = self._idempotency_key(work_item.tenant_id, work_item.source_system, invoice.source_id)
            entry = self.ledger.claim(
                work_item.tenant_id,
                work_item.source_system,
                invoice.source_id,
                work_item.target_system,
                self.semantic_version,
                idempotency_key=idempotency_key,
            )
            if entry.state == "claimed":
                self._emit_transition(entry, transition="claimed", run_id=run_id)
            is_terminal = self._process_invoice(
                entry=entry,
                invoice=invoice,
                target=target,
                idempotency_key=idempotency_key,
                run_id=run_id,
            )
            terminalized = terminalized and is_terminal

        with Session(self.store.engine) as session:
            row = session.get(
                WorkItemRow,
                (work_item.tenant_id, work_item.source_system, work_item.target_system, work_item.work_item_id),
            )
            if row is None:
                return
            if terminalized:
                self.store.save_checkpoint(
                    work_item.tenant_id,
                    work_item.source_system,
                    work_item.target_system,
                    page.next_cursor,
                    is_source_exhausted=not page.has_more,
                    session=session,
                )
                row.status = "completed"
                self.store.update_run_status(
                    work_item.tenant_id,
                    work_item.source_system,
                    work_item.target_system,
                    run_id,
                    "completed",
                    session=session,
                )
                if page.has_more and self._is_binding_active(session, work_item):
                    session.flush()
                    next_work_item_id = uuid4().hex
                    session.add(
                        WorkItemRow(
                            tenant_id=work_item.tenant_id,
                            source_system=work_item.source_system,
                            target_system=work_item.target_system,
                            work_item_id=next_work_item_id,
                            status="pending",
                        )
                    )
                    self.store.create_run(
                        work_item.tenant_id,
                        work_item.source_system,
                        work_item.target_system,
                        next_work_item_id,
                        status="pending",
                        session=session,
                    )
            else:
                row.status = "pending"
            session.commit()

    @staticmethod
    def _is_binding_active(session: Session, work_item: WorkItemRow) -> bool:
        """Return whether the exact tenant binding still exists and remains active."""
        active_binding = session.execute(
            select(IntegrationBindingRow.tenant_id)
            .join(TenantRow, TenantRow.id == IntegrationBindingRow.tenant_id)
            .where(
                TenantRow.id == work_item.tenant_id,
                TenantRow.is_active.is_(True),
                IntegrationBindingRow.tenant_id == work_item.tenant_id,
                IntegrationBindingRow.source_system == work_item.source_system,
                IntegrationBindingRow.target_system == work_item.target_system,
                IntegrationBindingRow.is_active.is_(True),
            )
        ).first()
        return active_binding is not None

    def _process_invoice(
        self,
        *,
        entry: LedgerEntry,
        invoice,
        target: TargetConnector,
        idempotency_key: str,
        run_id: str,
    ) -> bool:
        """Apply ledger transitions around export attempts so replay and retries remain deterministic."""
        if entry.state in {"exported", "permanent_failure"}:
            return True

        for attempt in range(1, self.max_attempts + 1):
            try:
                exported = target.export_invoice(invoice, idempotency_key)
                with Session(self.store.engine) as session:
                    self.ledger.mark_exported(
                        entry,
                        target_record_id=exported.target_id,
                        session=session,
                    )
                    self.store.record_mapping(
                        tenant_id=entry.tenant_id,
                        source_system=entry.source_system,
                        source_id=entry.source_invoice_id,
                        target_system=entry.target_system,
                        target_id=exported.target_id,
                        idempotency_key=exported.idempotency_key,
                        session=session,
                    )
                    session.commit()
                self._emit_transition(entry, transition="exported", run_id=run_id)
                return True
            except RetryableSyncError as error:
                if attempt >= self.max_attempts:
                    self.ledger.mark_retryable(entry, reason=str(error))
                    self._emit_transition(entry, transition="retryable", reason=str(error), attempt=attempt, run_id=run_id)
                    return False
                delay = retry_delay_for_error(
                    error,
                    attempt_index=attempt,
                    base_delay_seconds=self.base_backoff_seconds,
                    jitter_ratio=self.jitter_ratio,
                    random_value=self.random_fn(),
                )
                self.sleep_fn(delay)
            except PermanentSyncError as error:
                self.ledger.mark_permanent_failure(entry, reason=str(error))
                self._emit_transition(entry, transition="final_failed", reason=str(error), attempt=attempt, run_id=run_id)
                return True
            except VerificationNeededSyncError as error:
                self.ledger.mark_verification_needed(entry, reason=str(error))
                self._emit_transition(entry, transition="verification_needed", reason=str(error), attempt=attempt, run_id=run_id)
                return False

        self.ledger.mark_retryable(entry, reason="retry attempts exhausted")
        self._emit_transition(entry, transition="retryable", reason="retry attempts exhausted", attempt=self.max_attempts, run_id=run_id)
        return False

    def _idempotency_key(self, tenant_id: str, source_system: str, source_id: str) -> str:
        """Build deterministic keys so retries and replay cannot create duplicate target exports."""
        return f"{tenant_id}:{source_system}:{source_id}:{self.semantic_version}"

    def _emit_transition(
        self,
        entry: LedgerEntry,
        transition: str,
        *,
        reason: str | None = None,
        attempt: int | None = None,
        run_id: str,
    ) -> None:
        """Emit transition metrics/logs and persist a sync_attempts row so reliability behavior is externally observable."""
        self.metrics.incr(f"sync_transition_{transition}_total")
        extra = {
            "tenant_id": entry.tenant_id,
            "source_system": entry.source_system,
            "source_invoice_id": entry.source_invoice_id,
            "target_system": entry.target_system,
            "semantic_version": entry.semantic_version,
            "transition": transition,
        }
        if reason is not None:
            extra["reason"] = reason
        if attempt is not None:
            extra["attempt"] = attempt
        self.logger.info(
            "sync_transition",
            extra=extra,
        )
        self.store.record_attempt(
            entry.tenant_id,
            entry.source_system,
            entry.target_system,
            run_id,
            transition,
        )
