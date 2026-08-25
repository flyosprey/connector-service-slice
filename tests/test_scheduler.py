from sqlalchemy.orm import Session

from invoice_sync.scheduler import SchedulerService
from invoice_sync.storage import IntegrationBindingRow, SQLiteStateStore, TenantRow


def _store(tmp_path):
    """Create isolated SQLite state so scheduler behavior can be validated deterministically."""
    store = SQLiteStateStore(tmp_path / "scheduler.db")
    store.initialize()
    return store


def test_scheduler_enqueues_work_per_active_binding(tmp_path):
    """Prove scheduler enqueues one pending item for each active tenant binding."""
    store = _store(tmp_path)
    with Session(store.engine) as session:
        session.add_all(
            [
                TenantRow(id="tenant_a", is_active=True),
                TenantRow(id="tenant_b", is_active=False),
                IntegrationBindingRow(
                    tenant_id="tenant_a",
                    source_system="source_a",
                    target_system="target_a",
                    is_active=True,
                    config=None,
                ),
                IntegrationBindingRow(
                    tenant_id="tenant_a",
                    source_system="source_disabled",
                    target_system="target_disabled",
                    is_active=False,
                    config=None,
                ),
                IntegrationBindingRow(
                    tenant_id="tenant_b",
                    source_system="source_b",
                    target_system="target_b",
                    is_active=True,
                    config=None,
                ),
            ]
        )
        session.commit()

    scheduler = SchedulerService(store)

    enqueued = scheduler.plan_once()
    items = scheduler.list_pending_items()

    assert enqueued == 1
    assert len(items) == 1
    assert items[0].tenant_id == "tenant_a"
    assert items[0].source_system == "source_a"
    assert items[0].target_system == "target_a"
    assert items[0].status == "pending"
