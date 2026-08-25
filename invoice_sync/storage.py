from pathlib import Path

from sqlalchemy import String, create_engine
from sqlalchemy.dialects.sqlite import insert as sqlite_insert
from sqlalchemy.orm import DeclarativeBase, Mapped, Session, mapped_column


class Base(DeclarativeBase):
    """Declarative ORM base so SQLite tables stay defined in one place."""
    pass


class CheckpointRow(Base):
    """Persist the last processed cursor per tenant and connector pair so syncs can resume safely."""

    __tablename__ = "checkpoints"

    tenant_id: Mapped[str] = mapped_column(String, primary_key=True)
    source_system: Mapped[str] = mapped_column(String, primary_key=True)
    target_system: Mapped[str] = mapped_column(String, primary_key=True)
    cursor: Mapped[str | None] = mapped_column(String, nullable=True)


class MappingRow(Base):
    """Persist source-to-target invoice links so exports remain idempotent and traceable."""

    __tablename__ = "mappings"

    tenant_id: Mapped[str] = mapped_column(String, primary_key=True)
    source_system: Mapped[str] = mapped_column(String, primary_key=True)
    source_id: Mapped[str] = mapped_column(String, primary_key=True)
    target_system: Mapped[str] = mapped_column(String, primary_key=True)
    target_id: Mapped[str] = mapped_column(String, nullable=False)
    idempotency_key: Mapped[str] = mapped_column(String, nullable=False)


class SQLiteStateStore:
    """Read and write sync state in SQLite so checkpoint and mapping data survive restarts."""

    def __init__(self, path: Path):
        """Create a store bound to a SQLite file so each test or tenant run can isolate state."""
        self.path = Path(path)
        self.engine = create_engine(f"sqlite+pysqlite:///{self.path}")

    def initialize(self) -> None:
        """Create the ORM tables up front so the sync layer can assume persistence exists."""
        Base.metadata.create_all(self.engine)

    def save_checkpoint(self, tenant_id: str, source_system: str, target_system: str, cursor: str | None) -> None:
        """Upsert the latest cursor so a failed run can resume from the same point later."""
        with Session(self.engine) as session:
            stmt = sqlite_insert(CheckpointRow).values(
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
            session.commit()

    def get_checkpoint(self, tenant_id: str, source_system: str, target_system: str) -> str | None:
        """Read the stored cursor for a tenant and connector pair so the sync engine knows where to continue."""
        with Session(self.engine) as session:
            row = session.get(CheckpointRow, (tenant_id, source_system, target_system))
            return None if row is None else row.cursor

    def record_mapping(
        self,
        tenant_id: str,
        source_system: str,
        source_id: str,
        target_system: str,
        target_id: str,
        idempotency_key: str,
    ) -> None:
        """Upsert the target mapping so the same source invoice is never exported twice."""
        with Session(self.engine) as session:
            stmt = sqlite_insert(MappingRow).values(
                tenant_id=tenant_id,
                source_system=source_system,
                source_id=source_id,
                target_system=target_system,
                target_id=target_id,
                idempotency_key=idempotency_key,
            )
            stmt = stmt.on_conflict_do_update(
                index_elements=["tenant_id", "source_system", "source_id", "target_system"],
                set_={
                    "target_id": stmt.excluded.target_id,
                    "idempotency_key": stmt.excluded.idempotency_key,
                },
            )
            session.execute(stmt)
            session.commit()

    def get_mapping(
        self, tenant_id: str, source_system: str, source_id: str, target_system: str
    ) -> dict[str, str] | None:
        """Fetch the stored target link so replay and dedupe can prove what was already exported."""
        with Session(self.engine) as session:
            row = session.get(MappingRow, (tenant_id, source_system, source_id, target_system))
            if row is None:
                return None
            return {"target_id": row.target_id, "idempotency_key": row.idempotency_key}
