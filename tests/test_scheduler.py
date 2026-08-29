import pytest
from sqlalchemy import insert, select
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


class _NoCallSource:
    """Fail loudly if the scheduler ever probes a source connector to decide binding eligibility."""

    def fetch_invoices(self, cursor=None):
        raise AssertionError("scheduler must not call source connectors to decide scheduling eligibility")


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


def test_scheduler_ignores_db_uniqueness_conflict_when_race_inserts_same_binding(tmp_path, monkeypatch):
    """Prove scheduler gracefully ignores duplicate enqueue races enforced by DB-level uniqueness.

    The conflicting row is inserted through the scheduler's own session, at the point in
    plan_once() right after its existing-active check already missed it (simulating another
    process winning the race), but strictly before this binding's own nested SAVEPOINT begins.
    That keeps the race committed as part of the outer transaction regardless of the nested
    insert's later rollback, without requiring two genuinely concurrent SQLite connections to
    hold overlapping open transactions -- a scenario real SQLite (correctly) does not allow once
    the pysqlite transaction handling bug is fixed.
    """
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
    original_is_exhausted = scheduler._is_binding_source_exhausted
    raced = {"done": False}

    def _race_then_decide(session, binding):
        if not raced["done"]:
            raced["done"] = True
            session.execute(
                insert(WorkItemRow).values(
                    tenant_id=binding.tenant_id,
                    source_system=binding.source_system,
                    target_system=binding.target_system,
                    work_item_id="race_work_item",
                    status="pending",
                )
            )
        return original_is_exhausted(session, binding)

    monkeypatch.setattr(scheduler, "_is_binding_source_exhausted", _race_then_decide)

    enqueued = scheduler.plan_once()

    assert enqueued == 0
    assert {(item.tenant_id, item.source_system, item.target_system, item.work_item_id) for item in scheduler.list_pending_items()} == {
        ("tenant_a", "source_a", "target_a", "race_work_item")
    }


def test_scheduler_skips_binding_with_persisted_exhausted_checkpoint_without_calling_source(tmp_path):
    """Prove a persisted exhausted checkpoint schedules zero work and never calls the source connector."""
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
    store.save_checkpoint("tenant_a", "source_a", "target_a", "9", is_source_exhausted=True)

    scheduler = SchedulerService(store, sources={"source_a": _NoCallSource()})

    enqueued = scheduler.plan_once()

    assert enqueued == 0
    assert scheduler.list_pending_items() == []


def test_scheduler_schedules_binding_with_no_checkpoint_without_calling_source(tmp_path):
    """Prove a binding with no persisted checkpoint yet schedules normally without probing the source."""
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

    scheduler = SchedulerService(store, sources={"source_a": _NoCallSource()})

    enqueued = scheduler.plan_once()
    items = scheduler.list_pending_items()

    assert enqueued == 1
    assert len(items) == 1
    assert items[0].source_system == "source_a"


def test_scheduler_schedules_binding_with_nonexhausted_persisted_checkpoint_without_calling_source(tmp_path):
    """Prove a persisted but non-exhausted checkpoint still schedules normally without probing the source."""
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
    store.save_checkpoint("tenant_a", "source_a", "target_a", "3", is_source_exhausted=False)

    scheduler = SchedulerService(store, sources={"source_a": _NoCallSource()})

    enqueued = scheduler.plan_once()
    items = scheduler.list_pending_items()

    assert enqueued == 1
    assert len(items) == 1
    assert items[0].source_system == "source_a"


def test_scheduler_atomically_rolls_back_earlier_enqueue_when_later_binding_decision_raises(tmp_path, monkeypatch):
    """Prove one binding's enqueue never survives when a later binding's scheduling decision raises.

    This reproduces a pysqlite SAVEPOINT/RELEASE durability caveat: without the documented
    SQLAlchemy pysqlite transaction event recipe, the first binding's nested-transaction insert
    can become durable on disk as soon as its SAVEPOINT is released, even though the surrounding
    Session never reaches session.commit() because a later binding's decision raises. This test
    must fail (reproduce the leak) before the engine event fix is applied.
    """
    store = _store(tmp_path)
    with Session(store.engine) as session:
        session.add(TenantRow(id="tenant_a", is_active=True))
        session.add_all(
            [
                IntegrationBindingRow(
                    tenant_id="tenant_a",
                    source_system="source_a",
                    target_system="target_a",
                    is_active=True,
                    config=None,
                ),
                IntegrationBindingRow(
                    tenant_id="tenant_a",
                    source_system="source_b",
                    target_system="target_b",
                    is_active=True,
                    config=None,
                ),
            ]
        )
        session.commit()

    original_get_checkpoint_state = store.get_checkpoint_state

    def _raising_get_checkpoint_state(tenant_id, source_system, target_system, session=None):
        """Simulate the second binding's scheduling decision raising, as a controlled failure-injection hook."""
        if source_system == "source_b":
            raise RuntimeError("deliberate scheduler decision failure")
        return original_get_checkpoint_state(tenant_id, source_system, target_system, session=session)

    monkeypatch.setattr(store, "get_checkpoint_state", _raising_get_checkpoint_state)

    scheduler = SchedulerService(
        store,
        sources={"source_a": _NoCallSource(), "source_b": _NoCallSource()},
    )

    with pytest.raises(RuntimeError, match="deliberate scheduler decision failure"):
        scheduler.plan_once()

    with Session(store.engine) as fresh_session:
        work_items = fresh_session.execute(select(WorkItemRow)).scalars().all()
        runs = fresh_session.execute(select(SyncRunRow)).scalars().all()

    assert work_items == []
    assert runs == []
