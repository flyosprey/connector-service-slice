# Sync Runs/Attempts Instrumentation and Drift Demo

## Problem

The `sync_runs` and `sync_attempts` tables exist in the schema (per the original
production-reliability design) but no service code ever writes to them — they
were scaffolded to satisfy a schema-existence test and never wired into
`SchedulerService`/`WorkerService`. Separately, `demo_lifecycle.py` never shows
a real reconciliation drift because its two demo invoices always sync
cleanly, so `reconciliation_drifts` always reports `in_sync`.

This spec closes both gaps: real instrumentation writes to `sync_runs` and
`sync_attempts` during normal scheduling/processing, and the demo is extended
with a third invoice that produces a genuine drift.

## Goals

- `SchedulerService.plan_once()` and `WorkerService` populate `sync_runs` and
  `sync_attempts` as a side effect of normal operation (not demo-only).
- `demo_lifecycle.py` prints run/attempt counts sourced from these tables.
- `demo_lifecycle.py` demonstrates a real `reconciliation_drifts` row via a
  third invoice (`inv_3`) that fails permanently.

## Non-Goals

- No new Ops API endpoints exposing `sync_runs`/`sync_attempts`/drift data.
- No change to `main.py`'s simple demo (only `demo_lifecycle.py` and the
  fixture file change; `main.py` picks up `inv_3` automatically but its plain
  `FakeTargetConnector` exports it successfully, so its behavior/output is
  otherwise unaffected — its printed line format doesn't change).
- No retry/backoff or scheduling-policy changes.

## Design

### Run/attempt mapping

- **`run_id = work_item_id`.** One `sync_runs` row per `WorkItemRow`, sharing
  its composite key `(tenant_id, source_system, target_system, run_id)`.
- `SchedulerService.plan_once()` inserts a `sync_runs` row with
  `status="pending"` in the same transaction it inserts the `WorkItemRow`.
- `WorkerService._process_item` updates the `sync_runs.status`:
  - `"in_progress"` immediately after the work item is claimed (start of
    `_process_item`).
  - `"completed"` when the page is fully terminalized (mirrors
    `WorkItemRow.status = "completed"`).
  - Left as `"in_progress"` when not terminalized (mirrors `WorkItemRow`
    going back to `"pending"` for reclaim — the run continues under the same
    `run_id` on the next claim).
- Each invoice-level ledger transition already computed in
  `_process_item`/`_process_invoice` (`claimed`, `exported`, `retryable`,
  `permanent_failure`, `verification_needed`, `final_failed`) writes one
  `sync_attempts` row: composite key `(tenant_id, source_system,
  target_system, run_id, attempt_id=uuid4().hex)`, `status=<transition
  name>`. This reuses the same data already passed to `_emit_transition`, so
  the write happens alongside that call (same call site, new helper
  `_record_attempt`).
- Row inserts use the existing `Session`/transaction boundaries already
  present in the surrounding code (no new transactions).

### Demo drift scenario

- Add a third invoice `inv_3` to `fixtures/demo_invoices.json` (same shape as
  `inv_1`/`inv_2`).
- `demo_lifecycle.py`'s `RetryOnceTarget` gains a rule: exporting `inv_3`
  always raises `PermanentSyncError("simulated permanently invalid invoice")`
  (no retry recovery, unlike the existing first-attempt-fails rule for the
  other invoices).
- Because `FixtureSourceConnector` pages at `batch_size=2`, the existing
  single `scheduler.plan_once()` + `worker.process_next()` cycle only
  processes page 1 (`inv_1`, `inv_2`). The demo adds a **second** cycle
  (`scheduler.plan_once()` + `worker.process_next()`) to process page 2
  (`inv_3`), producing a second `sync_runs` row.
- `inv_3` ends in ledger state `permanent_failure` with no
  `invoice_mappings` row. `reconcile_window` classifies this as
  `missing_in_target` (per existing `classify_drift` logic: `not
  has_mapping` short-circuits before checking `target_state`) — a real open
  drift row.

### Demo output changes

`run_demo()` in `demo_lifecycle.py` gains:

- Step 2 text includes a run/attempt summary, e.g.:
  `"2. worker processing: exported 2 invoices; retryable failure recovered
  after N target attempts; checkpoint=2; sync_runs=1 (status=completed);
  sync_attempts=4 (claimed x2, exported x2)"` (exact attempt counts/labels
  derived from the actual rows written, not hardcoded).
- A new step (renumbering the existing replay/trace/reconciliation steps)
  processes `inv_3`'s page and reports its run/attempt outcome, e.g.:
  `"3. second run (page 2): sync_runs=1 (status=completed);
  sync_attempts=2 (claimed, final_failed); inv_3 permanently failed as
  expected"`.
- The final reconciliation step's window extends to cover `inv_3` (end
  cursor `"inv_3"`) and prints the real drift list instead of `"in_sync"`,
  e.g.: `"6. reconciliation: drifts=[{'source_invoice_id': 'inv_3',
  'drift_type': 'missing_in_target', ...}]"`.

## Testing

- Extend `tests/test_worker.py` (or add `tests/test_sync_runs.py`) to assert
  `WorkerService` writes/updates `sync_runs` and `sync_attempts` rows with
  expected statuses across success, retryable-recovery, and
  permanent-failure paths.
- Extend `tests/test_scheduler.py` to assert `plan_once()` inserts a
  matching `sync_runs` row per enqueued work item.
- Extend `tests/test_demo_lifecycle.py` for the new output lines and the
  real drift assertion.
- Run full suite (`pytest -q`) to confirm no regression in `main.py`'s
  simpler demo path (which now processes 3 invoices but only asserts on
  `exported`/`skipped` counts already covered by existing tests, if any —
  verify and update if `main.py` behavior is asserted anywhere).

## Risks / Open Questions

- None outstanding — all scope decisions confirmed with user during
  brainstorming (real instrumentation vs. demo-only simulation; run/attempt
  mapping; drift scenario; no new API surface).
