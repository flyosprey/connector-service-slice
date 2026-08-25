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
