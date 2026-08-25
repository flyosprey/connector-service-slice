from invoice_sync.repositories.sync_state import Base


def test_reliability_tables_exist():
    """Prove production reliability tables are declared so schema creation is complete."""
    expected = {
        "tenants",
        "integration_bindings",
        "sync_checkpoints",
        "idempotency_ledger",
        "invoice_mappings",
        "sync_runs",
        "sync_attempts",
        "reconciliation_drifts",
        "work_items",
    }
    actual = set(Base.metadata.tables.keys())
    assert expected.issubset(actual)


def test_sync_run_keys_are_tenant_scoped():
    """Prove sync runs cannot collide across tenants because tenant dimensions are part of the PK."""
    table = Base.metadata.tables["sync_runs"]
    assert set(table.primary_key.columns.keys()) == {
        "tenant_id",
        "source_system",
        "target_system",
        "run_id",
    }


def test_sync_attempts_are_tenant_scoped_and_linked_to_runs():
    """Prove attempts are tenant-scoped and bound to an existing run via composite FK."""
    table = Base.metadata.tables["sync_attempts"]
    assert set(table.primary_key.columns.keys()) == {
        "tenant_id",
        "source_system",
        "target_system",
        "run_id",
        "attempt_id",
    }

    fk_constraints = list(table.foreign_key_constraints)
    assert len(fk_constraints) == 1
    fk = fk_constraints[0]
    assert [col.name for col in fk.columns] == [
        "tenant_id",
        "source_system",
        "target_system",
        "run_id",
    ]
    assert [element.column.table.name for element in fk.elements] == [
        "sync_runs",
        "sync_runs",
        "sync_runs",
        "sync_runs",
    ]
    assert [element.column.name for element in fk.elements] == [
        "tenant_id",
        "source_system",
        "target_system",
        "run_id",
    ]


def test_work_items_keys_are_tenant_scoped():
    """Prove work items are keyed by tenant dimensions to avoid cross-tenant ambiguity."""
    table = Base.metadata.tables["work_items"]
    assert set(table.primary_key.columns.keys()) == {
        "tenant_id",
        "source_system",
        "target_system",
        "work_item_id",
    }


def test_work_items_have_partial_unique_index_for_active_statuses():
    """Prove active work item dedupe is enforced by DB-level partial unique index."""
    table = Base.metadata.tables["work_items"]
    active_index = next((index for index in table.indexes if index.name == "uq_work_items_active_binding"), None)

    assert active_index is not None
    assert active_index.unique is True
    assert [column.name for column in active_index.columns] == [
        "tenant_id",
        "source_system",
        "target_system",
    ]
    assert active_index.dialect_options["sqlite"]["where"] is not None
