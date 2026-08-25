from pathlib import Path
import sqlite3


class SQLiteStateStore:
    def __init__(self, path: Path):
        self.path = Path(path)

    def initialize(self) -> None:
        with self._connect() as conn:
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS checkpoints (
                    tenant_id TEXT NOT NULL,
                    source_system TEXT NOT NULL,
                    target_system TEXT NOT NULL,
                    cursor TEXT,
                    PRIMARY KEY (tenant_id, source_system, target_system)
                )
                """
            )
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS mappings (
                    tenant_id TEXT NOT NULL,
                    source_system TEXT NOT NULL,
                    source_id TEXT NOT NULL,
                    target_system TEXT NOT NULL,
                    target_id TEXT NOT NULL,
                    idempotency_key TEXT NOT NULL,
                    PRIMARY KEY (tenant_id, source_system, source_id, target_system)
                )
                """
            )

    def save_checkpoint(self, tenant_id: str, source_system: str, target_system: str, cursor: str | None) -> None:
        with self._connect() as conn:
            conn.execute(
                """
                INSERT INTO checkpoints (tenant_id, source_system, target_system, cursor)
                VALUES (?, ?, ?, ?)
                ON CONFLICT(tenant_id, source_system, target_system)
                DO UPDATE SET cursor = excluded.cursor
                """,
                (tenant_id, source_system, target_system, cursor),
            )

    def get_checkpoint(self, tenant_id: str, source_system: str, target_system: str) -> str | None:
        with self._connect() as conn:
            row = conn.execute(
                """
                SELECT cursor
                FROM checkpoints
                WHERE tenant_id = ? AND source_system = ? AND target_system = ?
                """,
                (tenant_id, source_system, target_system),
            ).fetchone()
            return None if row is None else row[0]

    def record_mapping(
        self,
        tenant_id: str,
        source_system: str,
        source_id: str,
        target_system: str,
        target_id: str,
        idempotency_key: str,
    ) -> None:
        with self._connect() as conn:
            conn.execute(
                """
                INSERT INTO mappings (
                    tenant_id, source_system, source_id, target_system, target_id, idempotency_key
                )
                VALUES (?, ?, ?, ?, ?, ?)
                ON CONFLICT(tenant_id, source_system, source_id, target_system)
                DO UPDATE SET
                    target_id = excluded.target_id,
                    idempotency_key = excluded.idempotency_key
                """,
                (tenant_id, source_system, source_id, target_system, target_id, idempotency_key),
            )

    def get_mapping(
        self, tenant_id: str, source_system: str, source_id: str, target_system: str
    ) -> dict[str, str] | None:
        with self._connect() as conn:
            row = conn.execute(
                """
                SELECT target_id, idempotency_key
                FROM mappings
                WHERE tenant_id = ? AND source_system = ? AND source_id = ? AND target_system = ?
                """,
                (tenant_id, source_system, source_id, target_system),
            ).fetchone()
            if row is None:
                return None
            return {"target_id": row[0], "idempotency_key": row[1]}

    def _connect(self) -> sqlite3.Connection:
        conn = sqlite3.connect(self.path)
        conn.row_factory = sqlite3.Row
        return conn
