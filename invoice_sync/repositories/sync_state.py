from pathlib import Path
from uuid import uuid4

from pydantic import BaseModel, ConfigDict
from sqlalchemy import Boolean, ForeignKeyConstraint, Index, String, create_engine, event, text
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
    is_source_exhausted: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)


class CheckpointState(BaseModel):
    """Snapshot a durable checkpoint so callers can tell a fresh binding apart from one whose most recent source page was fully exhausted."""

    model_config = ConfigDict(frozen=True)

    cursor: str | None
    is_source_exhausted: bool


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
        self._configure_pysqlite_transactions()

    def _configure_pysqlite_transactions(self) -> None:
        """Apply the documented SQLAlchemy pysqlite recipe so SAVEPOINT/RELEASE respect the surrounding transaction.

        Without this, pysqlite's own implicit transaction handling can treat a SAVEPOINT issued
        outside of an already-open transaction as if it opened one, so a later RELEASE SAVEPOINT
        can commit that data to disk immediately. That makes `session.begin_nested()` blocks used
        by the scheduler/worker durable even when the surrounding Session never calls commit() and
        an unrelated later step raises. Disabling pysqlite's isolation_level and issuing BEGIN
        explicitly on SQLAlchemy's "begin" event keeps SAVEPOINT/RELEASE properly nested inside one
        real transaction that only becomes durable on an explicit commit. WAL journal mode is also
        enabled so a writer committing on one connection does not need to wait for an unrelated,
        still-open read transaction on another connection to finish (readers no longer block
        writers), which keeps this correctness fix compatible with realistic concurrent access.
        """

        @event.listens_for(self.engine, "connect")
        def _set_pysqlite_autocommit_mode(dbapi_connection, connection_record):
            dbapi_connection.isolation_level = None
            dbapi_connection.execute("PRAGMA journal_mode=WAL")

        @event.listens_for(self.engine, "begin")
        def _emit_explicit_begin(conn):
            conn.exec_driver_sql("BEGIN")

    def initialize(self) -> None:
        """Create the ORM tables up front so the sync layer can assume persistence exists."""
        Base.metadata.create_all(self.engine)
        self._migrate_sync_checkpoints_exhaustion_column()

    def _migrate_sync_checkpoints_exhaustion_column(self) -> None:
        """Safely add the exhaustion marker column to database files created before this feature existed.

        `create_all()` only creates missing tables; it never alters an already-existing table's
        columns. So a pre-existing sync_checkpoints table from an older schema version needs an
        explicit, idempotent ALTER TABLE guarded by a PRAGMA table_info check.
        """
        with self.engine.begin() as conn:
            columns = {row[1] for row in conn.exec_driver_sql("PRAGMA table_info(sync_checkpoints)").fetchall()}
            if "is_source_exhausted" not in columns:
                conn.exec_driver_sql(
                    "ALTER TABLE sync_checkpoints ADD COLUMN is_source_exhausted BOOLEAN NOT NULL DEFAULT 0"
                )

    def save_checkpoint(
        self,
        tenant_id: str,
        source_system: str,
        target_system: str,
        cursor: str | None,
        is_source_exhausted: bool = False,
        session: Session | None = None,
    ) -> None:
        """Upsert the latest cursor and exhaustion marker so a failed run can resume from the same point later."""
        if session is None:
            with Session(self.engine) as own_session:
                self.save_checkpoint(
                    tenant_id,
                    source_system,
                    target_system,
                    cursor,
                    is_source_exhausted=is_source_exhausted,
                    session=own_session,
                )
                own_session.commit()
            return

        stmt = sqlite_insert(SyncCheckpointRow).values(
            tenant_id=tenant_id,
            source_system=source_system,
            target_system=target_system,
            cursor=cursor,
            is_source_exhausted=is_source_exhausted,
        )
        stmt = stmt.on_conflict_do_update(
            index_elements=["tenant_id", "source_system", "target_system"],
            set_={"cursor": stmt.excluded.cursor, "is_source_exhausted": stmt.excluded.is_source_exhausted},
        )
        session.execute(stmt)

    def get_checkpoint_state(
        self,
        tenant_id: str,
        source_system: str,
        target_system: str,
        session: Session | None = None,
    ) -> CheckpointState | None:
        """Return None when no checkpoint has ever been persisted, else the durable cursor and exhaustion marker together.

        Distinguishing "no checkpoint yet" (None) from "checkpoint exists and its source is exhausted"
        is what lets callers like the scheduler skip work only when a page was truly ever processed
        to completion, rather than mistaking a brand-new binding for one with nothing left to do.
        """
        if session is None:
            with Session(self.engine) as own_session:
                return self.get_checkpoint_state(tenant_id, source_system, target_system, session=own_session)

        row = session.get(SyncCheckpointRow, (tenant_id, source_system, target_system))
        if row is None:
            return None
        return CheckpointState(cursor=row.cursor, is_source_exhausted=row.is_source_exhausted)

    def get_checkpoint(self, tenant_id: str, source_system: str, target_system: str) -> str | None:
        """Read the stored cursor for a tenant and connector pair so the sync engine knows where to continue."""
        state = self.get_checkpoint_state(tenant_id, source_system, target_system)
        return None if state is None else state.cursor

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
