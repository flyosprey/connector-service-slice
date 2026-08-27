from invoice_sync.repositories.sync_state import SQLiteStateStore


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


from sqlalchemy.orm import Session

from invoice_sync.repositories.sync_state import SQLiteStateStore, SyncAttemptRow, SyncRunRow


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
