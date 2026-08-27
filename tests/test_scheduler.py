from sqlalchemy import event
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import Session

from invoice_sync.services.scheduler import SchedulerService
from invoice_sync.repositories.sync_state import (
    IntegrationBindingRow,
    SQLiteStateStore,
    SyncRunRow,
    TenantRow,
    WorkItemRow,
)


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



def test_scheduler_creates_a_sync_run_row_per_enqueued_work_item(tmp_path):
    """Prove plan_once() creates a matching sync_runs row so runs are observable from creation."""
    store = _store(tmp_path)
    with Session(store.engine) as session:
        session.add(TenantRow(id="tenant_a", is_active=True))
        session.add(
            IntegrationBindingRow(
                tenant_id="tenant_a",
                source_system="source_a",
                target_system="target_a",
                is_active=True,
                config=None,
            )
        )
        session.commit()

    scheduler = SchedulerService(store)
    scheduler.plan_once()
    items = scheduler.list_pending_items()

    assert len(items) == 1
    with Session(store.engine) as session:
        run = session.get(
            SyncRunRow,
            ("tenant_a", "source_a", "target_a", items[0].work_item_id),
        )
    assert run is not None
    assert run.status == "pending"


def test_scheduler_does_not_enqueue_duplicate_pending_or_in_progress_items(tmp_path):
    """Prove scheduler skips bindings that already have active queued work to prevent duplicate processing."""
    store = _store(tmp_path)
    with Session(store.engine) as session:
        session.add(TenantRow(id="tenant_a", is_active=True))
        session.add(
            IntegrationBindingRow(
                tenant_id="tenant_a",
                source_system="source_a",
                target_system="target_a",
                is_active=True,
                config=None,
            )
        )
        session.add_all(
            [
                IntegrationBindingRow(
                    tenant_id="tenant_a",
                    source_system="source_b",
                    target_system="target_b",
                    is_active=True,
                    config=None,
                ),
                IntegrationBindingRow(
                    tenant_id="tenant_a",
                    source_system="source_c",
                    target_system="target_c",
                    is_active=True,
                    config=None,
                ),
            ]
        )
        session.add_all(
            [
                # Existing active work should block duplicate scheduling.
                WorkItemRow(
                    tenant_id="tenant_a",
                    source_system="source_a",
                    target_system="target_a",
                    work_item_id="existing_pending",
                    status="pending",
                ),
                WorkItemRow(
                    tenant_id="tenant_a",
                    source_system="source_b",
                    target_system="target_b",
                    work_item_id="existing_in_progress",
                    status="in_progress",
                ),
                # Completed work should not block scheduling a new run.
                WorkItemRow(
                    tenant_id="tenant_a",
                    source_system="source_c",
                    target_system="target_c",
                    work_item_id="old_completed",
                    status="completed",
                ),
            ]
        )
        session.commit()

    scheduler = SchedulerService(store)

    enqueued = scheduler.plan_once()
    pending_items = scheduler.list_pending_items()

    assert enqueued == 1
    assert len(pending_items) == 2
    assert {(item.source_system, item.target_system, item.status) for item in pending_items} == {
        ("source_a", "target_a", "pending"),
        ("source_c", "target_c", "pending"),
    }


def test_work_items_db_guard_blocks_duplicate_active_binding_rows(tmp_path):
    """Prove DB prevents multiple active work rows for the same binding regardless of app checks."""
    store = _store(tmp_path)
    with Session(store.engine) as session:
        session.add_all(
            [
                WorkItemRow(
                    tenant_id="tenant_a",
                    source_system="source_a",
                    target_system="target_a",
                    work_item_id="w1",
                    status="pending",
                ),
                WorkItemRow(
                    tenant_id="tenant_a",
                    source_system="source_a",
                    target_system="target_a",
                    work_item_id="w2",
                    status="in_progress",
                ),
            ]
        )

        try:
            session.commit()
            assert False, "commit should fail on duplicate active work items"
        except IntegrityError:
            pass


def test_scheduler_ignores_db_uniqueness_conflict_when_race_inserts_same_binding(tmp_path):
    """Prove scheduler gracefully ignores duplicate enqueue races enforced by DB-level uniqueness."""
    store = _store(tmp_path)
    with Session(store.engine) as session:
        session.add(TenantRow(id="tenant_a", is_active=True))
        session.add(
            IntegrationBindingRow(
                tenant_id="tenant_a",
                source_system="source_a",
                target_system="target_a",
                is_active=True,
                config=None,
            )
        )
        session.commit()

    scheduler = SchedulerService(store)
    raced = {"done": False}

    def _race_insert_pending(session, flush_context, instances):
        if raced["done"]:
            return
        for row in session.new:
            if isinstance(row, WorkItemRow):
                raced["done"] = True
                with Session(store.engine) as race_session:
                    race_session.add(
                        WorkItemRow(
                            tenant_id=row.tenant_id,
                            source_system=row.source_system,
                            target_system=row.target_system,
                            work_item_id="race_work_item",
                            status="pending",
                        )
                    )
                    race_session.commit()
                return

    event.listen(Session, "before_flush", _race_insert_pending)
    try:
        enqueued = scheduler.plan_once()
    finally:
        event.remove(Session, "before_flush", _race_insert_pending)

    assert enqueued == 0
    assert {(item.tenant_id, item.source_system, item.target_system, item.work_item_id) for item in scheduler.list_pending_items()} == {
        ("tenant_a", "source_a", "target_a", "race_work_item")
    }
