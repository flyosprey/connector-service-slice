from pathlib import Path
from uuid import uuid4

from sqlalchemy import Boolean, ForeignKeyConstraint, Index, String, create_engine, text
from sqlalchemy.dialects.sqlite import insert as sqlite_insert
from sqlalchemy.orm import DeclarativeBase, Mapped, Session, mapped_column


class Base(DeclarativeBase):
    """Declarative ORM base so SQLite tables stay defined in one place."""
    pass


class TenantRow(Base):
    """Represent a tenant so all reliability state can stay explicitly tenant-scoped."""

    __tablename__ = "tenants"

    id: Mapped[str] = mapped_column(String, primary_key=True)
    is_active: Mapped[bool] = mapped_column(Boolean, nullable=False, default=True)


class IntegrationBindingRow(Base):
    """Represent one source/target integration binding for a tenant."""

    __tablename__ = "integration_bindings"

    tenant_id: Mapped[str] = mapped_column(String, primary_key=True)
    source_system: Mapped[str] = mapped_column(String, primary_key=True)
    target_system: Mapped[str] = mapped_column(String, primary_key=True)
    is_active: Mapped[bool] = mapped_column(Boolean, nullable=False, default=True)
    config: Mapped[str | None] = mapped_column(String, nullable=True)


class SyncCheckpointRow(Base):
    """Persist the last processed cursor per tenant binding so sync runs can resume safely."""

    __tablename__ = "sync_checkpoints"

    tenant_id: Mapped[str] = mapped_column(String, primary_key=True)
    source_system: Mapped[str] = mapped_column(String, primary_key=True)
    target_system: Mapped[str] = mapped_column(String, primary_key=True)
    cursor: Mapped[str | None] = mapped_column(String, nullable=True)


class IdempotencyLedgerRow(Base):
    """Track per-invoice idempotency transitions for exactly-once export semantics."""

    __tablename__ = "idempotency_ledger"

    tenant_id: Mapped[str] = mapped_column(String, primary_key=True)
    source_system: Mapped[str] = mapped_column(String, primary_key=True)
    source_invoice_id: Mapped[str] = mapped_column(String, primary_key=True)
    target_system: Mapped[str] = mapped_column(String, primary_key=True)
    semantic_version: Mapped[str] = mapped_column(String, primary_key=True)
    state: Mapped[str] = mapped_column(String, nullable=False)
    idempotency_key: Mapped[str] = mapped_column(String, nullable=False)
    target_record_id: Mapped[str | None] = mapped_column(String, nullable=True)
    reason: Mapped[str | None] = mapped_column(String, nullable=True)


class InvoiceMappingRow(Base):
    """Persist source-to-target invoice links so exports remain idempotent and traceable."""

    __tablename__ = "invoice_mappings"

    tenant_id: Mapped[str] = mapped_column(String, primary_key=True)
    source_system: Mapped[str] = mapped_column(String, primary_key=True)
    source_invoice_id: Mapped[str] = mapped_column(String, primary_key=True)
    target_system: Mapped[str] = mapped_column(String, primary_key=True)
    target_record_id: Mapped[str] = mapped_column(String, nullable=False)
    idempotency_key: Mapped[str] = mapped_column(String, nullable=False)


class SyncRunRow(Base):
    """Track tenant-scoped sync run records for operator traceability."""

    __tablename__ = "sync_runs"

    tenant_id: Mapped[str] = mapped_column(String, primary_key=True)
    source_system: Mapped[str] = mapped_column(String, primary_key=True)
    target_system: Mapped[str] = mapped_column(String, primary_key=True)
    run_id: Mapped[str] = mapped_column(String, primary_key=True)
    status: Mapped[str] = mapped_column(String, nullable=False)


class SyncAttemptRow(Base):
    """Track individual sync attempts so retries and failures can be audited."""

    __tablename__ = "sync_attempts"

    __table_args__ = (
        ForeignKeyConstraint(
            ["tenant_id", "source_system", "target_system", "run_id"],
            [
                "sync_runs.tenant_id",
                "sync_runs.source_system",
                "sync_runs.target_system",
                "sync_runs.run_id",
            ],
        ),
    )

    tenant_id: Mapped[str] = mapped_column(String, primary_key=True)
    source_system: Mapped[str] = mapped_column(String, primary_key=True)
    target_system: Mapped[str] = mapped_column(String, primary_key=True)
    run_id: Mapped[str] = mapped_column(String, primary_key=True)
    attempt_id: Mapped[str] = mapped_column(String, primary_key=True)
    status: Mapped[str] = mapped_column(String, nullable=False)


class ReconciliationDriftRow(Base):
    """Store detected tenant invoice drifts for explicit reconciliation workflows."""

    __tablename__ = "reconciliation_drifts"

    tenant_id: Mapped[str] = mapped_column(String, primary_key=True)
    source_system: Mapped[str] = mapped_column(String, primary_key=True)
    source_invoice_id: Mapped[str] = mapped_column(String, primary_key=True)
    target_system: Mapped[str] = mapped_column(String, primary_key=True)
    drift_type: Mapped[str] = mapped_column(String, nullable=False)
    status: Mapped[str] = mapped_column(String, nullable=False, default="open")


class WorkItemRow(Base):
    """Represent tenant-scoped queued work items for scheduler and worker loops."""

    __tablename__ = "work_items"
    __table_args__ = (
        Index(
            "uq_work_items_active_binding",
            "tenant_id",
            "source_system",
            "target_system",
            unique=True,
            sqlite_where=text("status IN ('pending', 'in_progress')"),
        ),
    )

    tenant_id: Mapped[str] = mapped_column(String, primary_key=True)
    source_system: Mapped[str] = mapped_column(String, primary_key=True)
    target_system: Mapped[str] = mapped_column(String, primary_key=True)
    work_item_id: Mapped[str] = mapped_column(String, primary_key=True)
    status: Mapped[str] = mapped_column(String, nullable=False)


class SQLiteStateStore:
    """Read and write sync state in SQLite so checkpoint and mapping data survive restarts."""

    def __init__(self, path: Path):
        """Create a store bound to a SQLite file so each test or tenant run can isolate state."""
        self.path = Path(path)
        self.engine = create_engine(f"sqlite+pysqlite:///{self.path}")

    def initialize(self) -> None:
        """Create the ORM tables up front so the sync layer can assume persistence exists."""
        Base.metadata.create_all(self.engine)

    def save_checkpoint(
        self,
        tenant_id: str,
        source_system: str,
        target_system: str,
        cursor: str | None,
        session: Session | None = None,
    ) -> None:
        """Upsert the latest cursor so a failed run can resume from the same point later."""
        if session is None:
            with Session(self.engine) as own_session:
                self.save_checkpoint(
                    tenant_id,
                    source_system,
                    target_system,
                    cursor,
                    session=own_session,
                )
                own_session.commit()
            return

        stmt = sqlite_insert(SyncCheckpointRow).values(
            tenant_id=tenant_id,
            source_system=source_system,
            target_system=target_system,
            cursor=cursor,
        )
        stmt = stmt.on_conflict_do_update(
            index_elements=["tenant_id", "source_system", "target_system"],
            set_={"cursor": stmt.excluded.cursor},
        )
        session.execute(stmt)

    def get_checkpoint(self, tenant_id: str, source_system: str, target_system: str) -> str | None:
        """Read the stored cursor for a tenant and connector pair so the sync engine knows where to continue."""
        with Session(self.engine) as session:
            row = session.get(SyncCheckpointRow, (tenant_id, source_system, target_system))
            return None if row is None else row.cursor

    def record_mapping(
        self,
        tenant_id: str,
        source_system: str,
        source_id: str,
        target_system: str,
        target_id: str,
        idempotency_key: str,
        session: Session | None = None,
    ) -> None:
        """Upsert the target mapping so the same source invoice is never exported twice."""
        if session is None:
            with Session(self.engine) as own_session:
                self.record_mapping(
                    tenant_id=tenant_id,
                    source_system=source_system,
                    source_id=source_id,
                    target_system=target_system,
                    target_id=target_id,
                    idempotency_key=idempotency_key,
                    session=own_session,
                )
                own_session.commit()
            return

        stmt = sqlite_insert(InvoiceMappingRow).values(
            tenant_id=tenant_id,
            source_system=source_system,
            source_invoice_id=source_id,
            target_system=target_system,
            target_record_id=target_id,
            idempotency_key=idempotency_key,
        )
        stmt = stmt.on_conflict_do_update(
            index_elements=["tenant_id", "source_system", "source_invoice_id", "target_system"],
            set_={
                "target_record_id": stmt.excluded.target_record_id,
                "idempotency_key": stmt.excluded.idempotency_key,
            },
        )
        session.execute(stmt)

    def get_mapping(
        self, tenant_id: str, source_system: str, source_id: str, target_system: str
    ) -> dict[str, str] | None:
        """Fetch the stored target link so replay and dedupe can prove what was already exported."""
        with Session(self.engine) as session:
            row = session.get(InvoiceMappingRow, (tenant_id, source_system, source_id, target_system))
            if row is None:
                return None
            return {"target_id": row.target_record_id, "idempotency_key": row.idempotency_key}

    def create_run(
        self,
        tenant_id: str,
        source_system: str,
        target_system: str,
        run_id: str,
        status: str = "pending",
        session: Session | None = None,
    ) -> None:
        """Insert a sync run row so scheduling and worker progress share one observability record."""
        if session is None:
            with Session(self.engine) as own_session:
                self.create_run(
                    tenant_id,
                    source_system,
                    target_system,
                    run_id,
                    status=status,
                    session=own_session,
                )
                own_session.commit()
            return

        session.add(
            SyncRunRow(
                tenant_id=tenant_id,
                source_system=source_system,
                target_system=target_system,
                run_id=run_id,
                status=status,
            )
        )

    def update_run_status(
        self,
        tenant_id: str,
        source_system: str,
        target_system: str,
        run_id: str,
        status: str,
        session: Session | None = None,
    ) -> None:
        """Update a run's status so operators can see scheduling/worker progress without re-deriving it."""
        if session is None:
            with Session(self.engine) as own_session:
                self.update_run_status(
                    tenant_id,
                    source_system,
                    target_system,
                    run_id,
                    status,
                    session=own_session,
                )
                own_session.commit()
            return

        row = session.get(SyncRunRow, (tenant_id, source_system, target_system, run_id))
        if row is not None:
            row.status = status

    def record_attempt(
        self,
        tenant_id: str,
        source_system: str,
        target_system: str,
        run_id: str,
        status: str,
        session: Session | None = None,
    ) -> str:
        """Insert one attempt row per invoice-level outcome so retries and failures stay auditable per run."""
        attempt_id = uuid4().hex
        if session is None:
            with Session(self.engine) as own_session:
                own_session.add(
                    SyncAttemptRow(
                        tenant_id=tenant_id,
                        source_system=source_system,
                        target_system=target_system,
                        run_id=run_id,
                        attempt_id=attempt_id,
                        status=status,
                    )
                )
                own_session.commit()
            return attempt_id

        session.add(
            SyncAttemptRow(
                tenant_id=tenant_id,
                source_system=source_system,
                target_system=target_system,
                run_id=run_id,
                attempt_id=attempt_id,
                status=status,
            )
        )
        return attempt_id
