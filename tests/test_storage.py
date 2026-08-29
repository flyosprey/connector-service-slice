from sqlalchemy.orm import Session

from invoice_sync.repositories.sync_state import SQLiteStateStore, SyncAttemptRow, SyncRunRow


def test_store_persists_checkpoint_and_mapping(tmp_path):
    """Prove checkpoints and mappings survive round-trips because sync resume depends on durable state."""
    store = SQLiteStateStore(tmp_path / "sync.db")
    store.initialize()

    store.save_checkpoint("tenant_a", "source_a", "target_a", "cursor_17")
    store.record_mapping(
        tenant_id="tenant_a",
        source_system="source_a",
        source_id="inv_1",
        target_system="target_a",
        target_id="tgt_1",
        idempotency_key="tenant_a:source_a:inv_1",
    )

    assert store.get_checkpoint("tenant_a", "source_a", "target_a") == "cursor_17"
    assert store.get_mapping("tenant_a", "source_a", "inv_1", "target_a") == {
        "target_id": "tgt_1",
        "idempotency_key": "tenant_a:source_a:inv_1",
    }


def test_record_mapping_upserts_existing_rows(tmp_path):
    """Prove repeated mapping writes overwrite cleanly because exports must stay idempotent."""
    store = SQLiteStateStore(tmp_path / "sync.db")
    store.initialize()

    store.record_mapping(
        tenant_id="tenant_a",
        source_system="source_a",
        source_id="inv_1",
        target_system="target_a",
        target_id="tgt_1",
        idempotency_key="first",
    )
    store.record_mapping(
        tenant_id="tenant_a",
        source_system="source_a",
        source_id="inv_1",
        target_system="target_a",
        target_id="tgt_2",
        idempotency_key="second",
    )

    assert store.get_mapping("tenant_a", "source_a", "inv_1", "target_a") == {
        "target_id": "tgt_2",
        "idempotency_key": "second",
    }


def test_create_run_and_update_run_status(tmp_path):
    """Prove sync run rows can be created and their status updated so runs are auditable end to end."""
    store = SQLiteStateStore(tmp_path / "sync.db")
    store.initialize()

    store.create_run("tenant_a", "source_a", "target_a", "run_1")
    with Session(store.engine) as session:
        run = session.get(SyncRunRow, ("tenant_a", "source_a", "target_a", "run_1"))
    assert run is not None
    assert run.status == "pending"

    store.update_run_status("tenant_a", "source_a", "target_a", "run_1", "completed")
    with Session(store.engine) as session:
        run = session.get(SyncRunRow, ("tenant_a", "source_a", "target_a", "run_1"))
    assert run.status == "completed"


def test_update_run_status_is_a_noop_for_unknown_run(tmp_path):
    """Prove updating a missing run does not raise so callers can update defensively."""
    store = SQLiteStateStore(tmp_path / "sync.db")
    store.initialize()

    store.update_run_status("tenant_a", "source_a", "target_a", "missing_run", "completed")


def test_record_attempt_writes_row_linked_to_run(tmp_path):
    """Prove attempt rows persist per run so per-invoice outcomes are auditable."""
    store = SQLiteStateStore(tmp_path / "sync.db")
    store.initialize()
    store.create_run("tenant_a", "source_a", "target_a", "run_1")

    attempt_id = store.record_attempt("tenant_a", "source_a", "target_a", "run_1", "claimed")

    with Session(store.engine) as session:
        attempt = session.get(
            SyncAttemptRow,
            ("tenant_a", "source_a", "target_a", "run_1", attempt_id),
        )
    assert attempt is not None
    assert attempt.status == "claimed"


def test_get_checkpoint_state_returns_none_when_no_checkpoint_exists(tmp_path):
    """Prove a binding with no persisted checkpoint yet is distinguishable from an exhausted one."""
    store = SQLiteStateStore(tmp_path / "sync.db")
    store.initialize()

    assert store.get_checkpoint_state("tenant_a", "source_a", "target_a") is None


def test_save_checkpoint_persists_exhaustion_marker_and_get_checkpoint_state_reflects_it(tmp_path):
    """Prove the exhaustion marker round-trips alongside the cursor so scheduling can trust durable state."""
    store = SQLiteStateStore(tmp_path / "sync.db")
    store.initialize()

    store.save_checkpoint("tenant_a", "source_a", "target_a", "cursor_5", is_source_exhausted=True)

    state = store.get_checkpoint_state("tenant_a", "source_a", "target_a")
    assert state is not None
    assert state.cursor == "cursor_5"
    assert state.is_source_exhausted is True

    store.save_checkpoint("tenant_a", "source_a", "target_a", "cursor_6", is_source_exhausted=False)

    updated_state = store.get_checkpoint_state("tenant_a", "source_a", "target_a")
    assert updated_state.cursor == "cursor_6"
    assert updated_state.is_source_exhausted is False


def test_save_checkpoint_defaults_to_not_exhausted_for_backward_compatible_callers(tmp_path):
    """Prove callers that omit the exhaustion flag keep the safe default so legacy call sites remain valid."""
    store = SQLiteStateStore(tmp_path / "sync.db")
    store.initialize()

    store.save_checkpoint("tenant_a", "source_a", "target_a", "cursor_1")

    state = store.get_checkpoint_state("tenant_a", "source_a", "target_a")
    assert state.is_source_exhausted is False


def test_initialize_migrates_pre_existing_sync_checkpoints_table_missing_exhaustion_column(tmp_path):
    """Prove initialize() safely adds the exhaustion column to a database file created before this feature existed."""
    import sqlite3

    db_path = tmp_path / "legacy.db"
    raw_connection = sqlite3.connect(str(db_path))
    try:
        raw_connection.execute(
            """
            CREATE TABLE sync_checkpoints (
                tenant_id VARCHAR NOT NULL,
                source_system VARCHAR NOT NULL,
                target_system VARCHAR NOT NULL,
                cursor VARCHAR,
                PRIMARY KEY (tenant_id, source_system, target_system)
            )
            """
        )
        raw_connection.execute(
            "INSERT INTO sync_checkpoints (tenant_id, source_system, target_system, cursor) VALUES (?, ?, ?, ?)",
            ("tenant_a", "source_a", "target_a", "legacy_cursor"),
        )
        raw_connection.commit()
    finally:
        raw_connection.close()

    store = SQLiteStateStore(db_path)
    store.initialize()

    state = store.get_checkpoint_state("tenant_a", "source_a", "target_a")
    assert state is not None
    assert state.cursor == "legacy_cursor"
    assert state.is_source_exhausted is False

    store.save_checkpoint("tenant_a", "source_a", "target_a", "new_cursor", is_source_exhausted=True)
    updated_state = store.get_checkpoint_state("tenant_a", "source_a", "target_a")
    assert updated_state.cursor == "new_cursor"
    assert updated_state.is_source_exhausted is True
