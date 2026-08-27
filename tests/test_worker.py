from sqlalchemy import select
from sqlalchemy.orm import Session

from invoice_sync.connectors import InvoiceBatch
from invoice_sync.models import Invoice
from invoice_sync.errors import PermanentSyncError, RateLimitSyncError, RetryableSyncError, VerificationNeededSyncError
from invoice_sync.services.telemetry import MetricsSink
from invoice_sync.repositories.sync_state import (
    IdempotencyLedgerRow,
    IntegrationBindingRow,
    SQLiteStateStore,
    SyncAttemptRow,
    SyncRunRow,
    TenantRow,
    WorkItemRow,
)
from invoice_sync.services.sync import calculate_retry_delay
from invoice_sync.services.worker import WorkerService


class _StaticSource:
    """Provide fixed pages keyed by cursor so worker tests can exercise deterministic pagination."""

    def __init__(self, pages: dict[str | None, InvoiceBatch]):
        """Store fixed cursor pages so tests can drive predictable source behavior."""
        self.pages = pages

    def fetch_invoices(self, cursor: str | None = None) -> InvoiceBatch:
        """Return the page for the cursor so tests can control terminal and non-terminal outcomes."""
        return self.pages[cursor]


class _RecordingTarget:
    """Record export attempts so worker tests can assert retries and tenant-safe behavior."""

    def __init__(self, fail_times: int = 0):
        """Configure transient failures so retry logic can be validated without network calls."""
        self.fail_times = fail_times
        self.calls = 0
        self.keys: list[str] = []

    def export_invoice(self, invoice: Invoice, idempotency_key: str):
        """Fail configured attempts then succeed to simulate retryable target instability."""
        self.calls += 1
        self.keys.append(idempotency_key)
        if self.calls <= self.fail_times:
            raise RetryableSyncError("temporary outage")

        return type("Exported", (), {"target_id": f"target_{invoice.source_id}", "idempotency_key": idempotency_key})()


class _RateLimitedTarget:
    """Raise a rate-limit once so worker tests can verify Retry-After handling."""

    def __init__(self, retry_after: str):
        """Store the server hint so the first export can surface it to retry logic."""
        self.retry_after = retry_after
        self.calls = 0

    def export_invoice(self, invoice: Invoice, idempotency_key: str):
        """Fail once with a rate-limit error, then return a successful export."""
        self.calls += 1
        if self.calls == 1:
            raise RateLimitSyncError("rate limited", retry_after=self.retry_after)

        return type("Exported", (), {"target_id": f"target_{invoice.source_id}", "idempotency_key": idempotency_key})()


class _ScenarioTarget:
    """Drive per-invoice export outcomes so telemetry transitions can be validated deterministically."""

    def __init__(self, outcomes: dict[str, str]):
        """Map source ids to outcomes so one test can cover success and failure transitions."""
        self.outcomes = outcomes

    def export_invoice(self, invoice: Invoice, idempotency_key: str):
        """Raise configured outcome errors or return success so transition metrics are observable."""
        outcome = self.outcomes.get(invoice.source_id, "exported")
        if outcome == "retryable":
            raise RetryableSyncError("temporary outage")
        if outcome == "verification_needed":
            raise VerificationNeededSyncError("ambiguous remote outcome")
        if outcome == "permanent_failure":
            raise RuntimeError("unsupported outcome")
        return type("Exported", (), {"target_id": f"target_{invoice.source_id}", "idempotency_key": idempotency_key})()


class _PermanentFailureTarget:
    """Always raise a permanent failure so worker tests can verify non-retryable outcomes deterministically."""

    def export_invoice(self, invoice, idempotency_key):
        raise PermanentSyncError("simulated permanent rejection")



def _store(tmp_path):
    """Create isolated store so worker tests can verify durable transitions and checkpoint writes."""
    store = SQLiteStateStore(tmp_path / "worker.db")
    store.initialize()
    return store


def _invoice(tenant_id: str, source_id: str, *, source_system: str = "source_a") -> Invoice:
    """Build normalized invoice fixtures so worker tests stay focused on orchestration behavior."""
    return Invoice(
        tenant_id=tenant_id,
        source_system=source_system,
        source_id=source_id,
        number=f"INV-{source_id}",
        customer_ref="cust_1",
        currency="EUR",
        status="open",
        total_amount=100,
    )


def _seed_binding_and_item(store: SQLiteStateStore, work_item_id: str = "w1") -> None:
    """Insert one active binding and pending work item so tests can call worker.process_next directly."""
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
        session.add(
            WorkItemRow(
                tenant_id="tenant_a",
                source_system="source_a",
                target_system="target_a",
                work_item_id=work_item_id,
                status="pending",
            )
        )
        session.commit()


def test_worker_processes_page_writes_mappings_and_advances_checkpoint_after_terminalization(tmp_path):
    """Prove worker marks exports terminal and advances checkpoint only after the whole page is terminal."""
    store = _store(tmp_path)
    _seed_binding_and_item(store)
    source = _StaticSource(
        {
            None: InvoiceBatch(
                invoices=[_invoice("tenant_a", "inv_1"), _invoice("tenant_a", "inv_2")],
                next_cursor="2",
                has_more=False,
            )
        }
    )
    target = _RecordingTarget()
    worker = WorkerService(
        store,
        sources={"source_a": source},
        targets={"target_a": target},
    )

    processed = worker.process_next()

    assert processed is True
    assert store.get_checkpoint("tenant_a", "source_a", "target_a") == "2"
    assert store.get_mapping("tenant_a", "source_a", "inv_1", "target_a") is not None
    assert store.get_mapping("tenant_a", "source_a", "inv_2", "target_a") is not None

    with Session(store.engine) as session:
        states = session.execute(select(IdempotencyLedgerRow.state).order_by(IdempotencyLedgerRow.source_invoice_id)).scalars().all()
        work_status = session.get(WorkItemRow, ("tenant_a", "source_a", "target_a", "w1")).status

    assert states == ["exported", "exported"]
    assert work_status == "completed"


def test_worker_retries_retryable_failures_with_jittered_backoff_and_keeps_checkpoint_when_non_terminal(tmp_path):
    """Prove retryable exhaustion records retryable state, uses jittered backoff, and blocks checkpoint advance."""
    store = _store(tmp_path)
    _seed_binding_and_item(store)
    source = _StaticSource(
        {
            None: InvoiceBatch(
                invoices=[_invoice("tenant_a", "inv_1")],
                next_cursor="1",
                has_more=False,
            )
        }
    )
    target = _RecordingTarget(fail_times=10)
    delays: list[float] = []
    worker = WorkerService(
        store,
        sources={"source_a": source},
        targets={"target_a": target},
        max_attempts=3,
        base_backoff_seconds=0.1,
        jitter_ratio=0.5,
        sleep_fn=delays.append,
        random_fn=lambda: 0.5,
    )

    processed = worker.process_next()

    assert processed is True
    assert store.get_checkpoint("tenant_a", "source_a", "target_a") is None
    with Session(store.engine) as session:
        row = session.get(IdempotencyLedgerRow, ("tenant_a", "source_a", "inv_1", "target_a", "v1"))
        work_status = session.get(WorkItemRow, ("tenant_a", "source_a", "target_a", "w1")).status

    assert row is not None
    assert row.state == "retryable"
    assert work_status == "pending"
    assert len(delays) == 2
    assert delays[0] > 0
    assert delays[1] > delays[0]


def test_worker_uses_retry_after_seconds_hint_before_resuming_export(tmp_path):
    """Prove worker sleeps for the server-directed delay because rate limits should override backoff."""
    store = _store(tmp_path)
    _seed_binding_and_item(store)
    source = _StaticSource(
        {
            None: InvoiceBatch(
                invoices=[_invoice("tenant_a", "inv_1")],
                next_cursor="1",
                has_more=False,
            )
        }
    )
    target = _RateLimitedTarget("5")
    delays: list[float] = []
    worker = WorkerService(
        store,
        sources={"source_a": source},
        targets={"target_a": target},
        max_attempts=3,
        base_backoff_seconds=0.1,
        jitter_ratio=0.5,
        sleep_fn=delays.append,
        random_fn=lambda: 0.5,
    )

    processed = worker.process_next()

    assert processed is True
    assert target.calls == 2
    assert delays == [5.0]


def test_worker_falls_back_to_configured_exponential_delay_for_malformed_retry_after(tmp_path):
    """Prove malformed Retry-After hints fall back to client backoff because the header is unusable."""
    store = _store(tmp_path)
    _seed_binding_and_item(store)
    source = _StaticSource(
        {
            None: InvoiceBatch(
                invoices=[_invoice("tenant_a", "inv_1")],
                next_cursor="1",
                has_more=False,
            )
        }
    )
    target = _RateLimitedTarget("not-a-delay")
    delays: list[float] = []
    worker = WorkerService(
        store,
        sources={"source_a": source},
        targets={"target_a": target},
        max_attempts=3,
        base_backoff_seconds=0.1,
        jitter_ratio=0.5,
        sleep_fn=delays.append,
        random_fn=lambda: 0.5,
    )

    processed = worker.process_next()

    assert processed is True
    assert target.calls == 2
    assert delays == [
        calculate_retry_delay(
            attempt_index=1,
            base_delay_seconds=0.1,
            jitter_ratio=0.5,
            random_value=0.5,
        )
    ]


def test_worker_enforces_tenant_safe_scope_for_invoice_processing(tmp_path):
    """Prove worker never writes cross-tenant data even if a connector returns a foreign-tenant invoice."""
    store = _store(tmp_path)
    _seed_binding_and_item(store)
    source = _StaticSource(
        {
            None: InvoiceBatch(
                invoices=[_invoice("tenant_b", "inv_foreign")],
                next_cursor="1",
                has_more=False,
            )
        }
    )
    target = _RecordingTarget()
    worker = WorkerService(
        store,
        sources={"source_a": source},
        targets={"target_a": target},
    )

    processed = worker.process_next()

    assert processed is True
    assert target.calls == 0
    assert store.get_mapping("tenant_b", "source_a", "inv_foreign", "target_a") is None
    with Session(store.engine) as session:
        ledger_row = session.get(IdempotencyLedgerRow, ("tenant_a", "source_a", "inv_foreign", "target_a", "v1"))
    assert ledger_row is not None
    assert ledger_row.state == "permanent_failure"


def test_worker_enforces_source_system_safe_scope_for_invoice_processing(tmp_path):
    """Prove worker rejects invoices from the wrong source system so bindings stay source-safe."""
    store = _store(tmp_path)
    _seed_binding_and_item(store)
    source = _StaticSource(
        {
            None: InvoiceBatch(
                invoices=[_invoice("tenant_a", "inv_wrong_source", source_system="source_b")],
                next_cursor="1",
                has_more=False,
            )
        }
    )
    target = _RecordingTarget()
    worker = WorkerService(
        store,
        sources={"source_a": source},
        targets={"target_a": target},
    )

    processed = worker.process_next()

    assert processed is True
    assert target.calls == 0
    assert store.get_mapping("tenant_a", "source_a", "inv_wrong_source", "target_a") is None
    with Session(store.engine) as session:
        ledger_row = session.get(IdempotencyLedgerRow, ("tenant_a", "source_a", "inv_wrong_source", "target_a", "v1"))
    assert ledger_row is not None
    assert ledger_row.state == "permanent_failure"
    assert ledger_row.reason == "source scope mismatch between work item and source invoice"


def test_worker_claim_retries_when_first_pending_row_is_claimed_concurrently(tmp_path, monkeypatch):
    """Prove worker skips a concurrently-claimed row and claims the next pending item instead."""
    store = _store(tmp_path)
    _seed_binding_and_item(store, work_item_id="w1")
    with Session(store.engine) as session:
        session.add(
            IntegrationBindingRow(
                tenant_id="tenant_a",
                source_system="source_b",
                target_system="target_b",
                is_active=True,
                config=None,
            )
        )
        session.add(
            WorkItemRow(
                tenant_id="tenant_a",
                source_system="source_b",
                target_system="target_b",
                work_item_id="w2",
                status="pending",
            )
        )
        session.commit()

    source = _StaticSource({None: InvoiceBatch(invoices=[], next_cursor=None, has_more=False)})
    worker = WorkerService(
        store,
        sources={"source_a": source, "source_b": source},
        targets={"target_a": _RecordingTarget(), "target_b": _RecordingTarget()},
    )

    original_try_claim = worker._try_claim_pending_item
    first_call = {"value": True}

    def _simulate_race(session, row):
        if first_call["value"]:
            first_call["value"] = False
            with Session(store.engine) as race_session:
                race_row = race_session.get(WorkItemRow, ("tenant_a", "source_a", "target_a", row.work_item_id))
                race_row.status = "in_progress"
                race_session.commit()
            return False
        return original_try_claim(session, row)

    monkeypatch.setattr(worker, "_try_claim_pending_item", _simulate_race)

    claimed = worker._claim_next_item()

    assert claimed is not None
    assert claimed.work_item_id == "w2"
    with Session(store.engine) as session:
        first = session.get(WorkItemRow, ("tenant_a", "source_a", "target_a", "w1"))
        second = session.get(WorkItemRow, ("tenant_a", "source_b", "target_b", "w2"))
    assert first is not None and first.status == "in_progress"
    assert second is not None and second.status == "in_progress"


def test_worker_rolls_back_exported_transition_when_mapping_write_fails(tmp_path, monkeypatch):
    """Prove ledger does not persist exported state if mapping write fails after target export."""
    store = _store(tmp_path)
    _seed_binding_and_item(store)
    source = _StaticSource(
        {
            None: InvoiceBatch(
                invoices=[_invoice("tenant_a", "inv_1")],
                next_cursor="1",
                has_more=False,
            )
        }
    )
    worker = WorkerService(
        store,
        sources={"source_a": source},
        targets={"target_a": _RecordingTarget()},
    )

    def _failing_record_mapping(*args, **kwargs):
        raise RuntimeError("mapping write failed")

    monkeypatch.setattr(store, "record_mapping", _failing_record_mapping)

    try:
        worker.process_next()
        assert False, "process_next should fail when mapping write fails"
    except RuntimeError as error:
        assert str(error) == "mapping write failed"

    with Session(store.engine) as session:
        ledger_row = session.get(IdempotencyLedgerRow, ("tenant_a", "source_a", "inv_1", "target_a", "v1"))
    assert ledger_row is not None
    assert ledger_row.state == "claimed"
    assert store.get_mapping("tenant_a", "source_a", "inv_1", "target_a") is None


def test_worker_rolls_back_checkpoint_when_checkpoint_write_fails(tmp_path, monkeypatch):
    """Prove checkpoint is not persisted when completion path fails before work-item commit."""
    store = _store(tmp_path)
    _seed_binding_and_item(store)
    source = _StaticSource(
        {
            None: InvoiceBatch(
                invoices=[_invoice("tenant_a", "inv_1")],
                next_cursor="1",
                has_more=False,
            )
        }
    )
    worker = WorkerService(
        store,
        sources={"source_a": source},
        targets={"target_a": _RecordingTarget()},
    )

    original_save_checkpoint = store.save_checkpoint

    def _failing_save_checkpoint(tenant_id, source_system, target_system, cursor, session=None):
        original_save_checkpoint(tenant_id, source_system, target_system, cursor, session=session)
        raise RuntimeError("checkpoint write failed")

    monkeypatch.setattr(store, "save_checkpoint", _failing_save_checkpoint)

    try:
        worker.process_next()
        assert False, "process_next should fail when checkpoint write fails"
    except RuntimeError as error:
        assert str(error) == "checkpoint write failed"

    assert store.get_checkpoint("tenant_a", "source_a", "target_a") is None
    with Session(store.engine) as session:
        work_row = session.get(WorkItemRow, ("tenant_a", "source_a", "target_a", "w1"))
    assert work_row is not None
    assert work_row.status == "in_progress"


def test_worker_emits_transition_metrics_for_operational_states(tmp_path, caplog):
    """Prove worker emits transition counters for claim, export, retryable, verification-needed, and final-failed paths."""
    caplog.set_level("INFO")
    store = _store(tmp_path)
    _seed_binding_and_item(store)
    source = _StaticSource(
        {
            None: InvoiceBatch(
                invoices=[
                    _invoice("tenant_a", "inv_exported"),
                    _invoice("tenant_a", "inv_retryable"),
                    _invoice("tenant_a", "inv_verification"),
                    _invoice("tenant_b", "inv_foreign"),
                ],
                next_cursor="4",
                has_more=False,
            )
        }
    )
    target = _ScenarioTarget(
        {
            "inv_retryable": "retryable",
            "inv_verification": "verification_needed",
        }
    )
    metrics = MetricsSink()
    worker = WorkerService(
        store,
        sources={"source_a": source},
        targets={"target_a": target},
        metrics=metrics,
        max_attempts=1,
    )

    processed = worker.process_next()

    assert processed is True
    assert metrics.counter("sync_transition_claimed_total") == 4
    assert metrics.counter("sync_transition_exported_total") == 1
    assert metrics.counter("sync_transition_retryable_total") == 1
    assert metrics.counter("sync_transition_verification_needed_total") == 1
    assert metrics.counter("sync_transition_final_failed_total") == 1
    transition_logs = [record for record in caplog.records if record.msg == "sync_transition"]
    assert len(transition_logs) == 8
    assert all(hasattr(record, "tenant_id") for record in transition_logs)
    assert {record.transition for record in transition_logs} == {
        "claimed",
        "exported",
        "retryable",
        "verification_needed",
        "final_failed",
    }


def test_worker_does_not_overcount_claimed_transition_for_mismatch_replays(tmp_path):
    """Prove mismatch paths only emit claimed telemetry when a claim is newly created."""
    store = _store(tmp_path)
    _seed_binding_and_item(store)
    with Session(store.engine) as session:
        session.add(
            IdempotencyLedgerRow(
                tenant_id="tenant_a",
                source_system="source_a",
                source_invoice_id="inv_foreign_existing",
                target_system="target_a",
                semantic_version="v1",
                state="permanent_failure",
                idempotency_key="tenant_a:source_a:inv_foreign_existing:v1",
                target_record_id=None,
                reason="tenant scope mismatch between work item and source invoice",
            )
        )
        session.commit()
    source = _StaticSource(
        {
            None: InvoiceBatch(
                invoices=[
                    _invoice("tenant_b", "inv_foreign_existing"),
                    _invoice("tenant_b", "inv_foreign_new"),
                ],
                next_cursor="2",
                has_more=False,
            )
        }
    )
    worker = WorkerService(
        store,
        sources={"source_a": source},
        targets={"target_a": _RecordingTarget()},
        metrics=MetricsSink(),
    )

    processed = worker.process_next()

    assert processed is True
    assert worker.metrics.counter("sync_transition_claimed_total") == 1
    assert worker.metrics.counter("sync_transition_final_failed_total") == 2


def test_worker_marks_run_completed_and_records_claimed_and_exported_attempts(tmp_path):
    """Prove a fully successful page marks its run completed and logs one claimed+exported attempt per invoice."""
    store = _store(tmp_path)
    _seed_binding_and_item(store, work_item_id="w1")
    store.create_run("tenant_a", "source_a", "target_a", "w1")
    source = _StaticSource(
        {
            None: InvoiceBatch(
                invoices=[_invoice("tenant_a", "inv_1"), _invoice("tenant_a", "inv_2")],
                next_cursor="2",
                has_more=False,
            )
        }
    )
    target = _RecordingTarget()
    worker = WorkerService(
        store,
        sources={"source_a": source},
        targets={"target_a": target},
    )

    worker.process_next()

    with Session(store.engine) as session:
        run = session.get(SyncRunRow, ("tenant_a", "source_a", "target_a", "w1"))
        attempt_statuses = session.execute(
            select(SyncAttemptRow.status).where(
                SyncAttemptRow.tenant_id == "tenant_a",
                SyncAttemptRow.source_system == "source_a",
                SyncAttemptRow.target_system == "target_a",
                SyncAttemptRow.run_id == "w1",
            )
        ).scalars().all()

    assert run is not None
    assert run.status == "completed"
    assert sorted(attempt_statuses) == ["claimed", "claimed", "exported", "exported"]


def test_worker_records_final_failed_attempt_for_permanent_failure(tmp_path):
    """Prove a permanently-failing export logs a claimed+final_failed attempt pair and still completes the run."""
    store = _store(tmp_path)
    _seed_binding_and_item(store, work_item_id="w1")
    store.create_run("tenant_a", "source_a", "target_a", "w1")
    source = _StaticSource(
        {
            None: InvoiceBatch(
                invoices=[_invoice("tenant_a", "inv_1")],
                next_cursor="1",
                has_more=False,
            )
        }
    )
    target = _PermanentFailureTarget()
    worker = WorkerService(
        store,
        sources={"source_a": source},
        targets={"target_a": target},
    )

    worker.process_next()

    with Session(store.engine) as session:
        run = session.get(SyncRunRow, ("tenant_a", "source_a", "target_a", "w1"))
        attempt_statuses = session.execute(
            select(SyncAttemptRow.status).where(
                SyncAttemptRow.tenant_id == "tenant_a",
                SyncAttemptRow.source_system == "source_a",
                SyncAttemptRow.target_system == "target_a",
                SyncAttemptRow.run_id == "w1",
            )
        ).scalars().all()

    assert run is not None
    assert run.status == "completed"
    assert sorted(attempt_statuses) == ["claimed", "final_failed"]


def test_worker_leaves_run_in_progress_when_page_is_not_terminalized(tmp_path):
    """Prove a run stays in_progress (not completed) while retryable work is still pending reclaim."""
    store = _store(tmp_path)
    _seed_binding_and_item(store, work_item_id="w1")
    store.create_run("tenant_a", "source_a", "target_a", "w1")
    source = _StaticSource(
        {
            None: InvoiceBatch(
                invoices=[_invoice("tenant_a", "inv_1")],
                next_cursor="1",
                has_more=False,
            )
        }
    )
    target = _RecordingTarget(fail_times=10)
    worker = WorkerService(
        store,
        sources={"source_a": source},
        targets={"target_a": target},
        max_attempts=1,
        sleep_fn=lambda _delay: None,
    )

    worker.process_next()

    with Session(store.engine) as session:
        run = session.get(SyncRunRow, ("tenant_a", "source_a", "target_a", "w1"))

    assert run is not None
    assert run.status == "in_progress"
