from invoice_sync.storage import Base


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
