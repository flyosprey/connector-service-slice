# Production Main Runner Design

## Goal

Make `main.py` run the same durable scheduler/worker pipeline as the
production-oriented application path while retaining its current local fixture
behavior: initialize `tenant_a`, synchronize the fixture invoices to the fake
target, and print a compact summary.

## Current problem

`main.py` currently calls `sync_tenant()` directly. That path writes only
checkpoints and mappings. It bypasses active tenant bindings, queued work
items, sync runs, sync attempts, the idempotency ledger, worker tenant/source
scope checks, and the worker's typed error state transitions. Conversely,
`demo_lifecycle.py` uses the intended scheduler/worker path, but contains
orchestration that a real application entry point should own.

## Architecture

`main.py` becomes the local runner composition root:

1. Open and initialize the `SYNC_DB_PATH` SQLite store.
2. Idempotently create the existing fixture tenant and active source/target
   binding when absent.
3. Construct the fixture source and fake target connector registry.
4. Construct `SchedulerService` and `WorkerService`.
5. Schedule work for the active binding and process it until the queue has no
   work created by that run.
6. Print a summary derived from the run's durable records.

The scheduler creates the first work item for an active binding. A worker
processes exactly one source page. If the source reports `has_more=True`, the
worker creates a successor pending work item in the same transaction that
persists the mapping, checkpoint, completion state, and run completion. It
does not create a successor if the page is incomplete due to retryable or
ambiguous results, because the same work item must be retried from its
unchanged checkpoint.

This preserves the current command's complete fixture synchronization without
using a direct alternate orchestration path. It provides a finite queue drain:
the final source page has no successor.

`demo_lifecycle.py` stays a test/demo-only composition wrapper. It calls the
same scheduler/worker pipeline, but substitutes a target that injects one
retryable failure and one permanent failure, and queries durable state to
explain the lifecycle.

## Data flow and state

```text
main.py
  -> initialize store / ensure fixture binding
  -> scheduler creates initial work item + sync run
  -> worker claims item, reads checkpoint, fetches source page
  -> ledger claim and target export
  -> mapping + ledger + checkpoint + completed run transaction
  -> worker creates successor work item + pending run when has_more
  -> main drains successor until none remains
```

The following tables are therefore used on the main path:

- `tenants` and `integration_bindings`: discover active eligible work.
- `work_items`: atomically coordinate each source page.
- `sync_runs` and `sync_attempts`: record run and invoice outcome history.
- `idempotency_ledger`: provide deterministic semantic export state.
- `invoice_mappings`: preserve source-to-target traceability and target ID.
- `sync_checkpoints`: make progress restart-safe.
- `reconciliation_drifts`: remains owned by explicit reconciliation, not the
  standard export loop.

## Error handling

- A retryable or verification-needed result leaves the current work item
  pending and does not create a successor or advance its checkpoint.
- A permanent failure is terminal for that invoice and permits page
  completion, retaining its ledger reason.
- Success writes mapping and ledger state in the same transaction.
- Any persistence failure rolls back the transaction; the work remains
  recoverable from durable state.

## Testing

Add tests that prove:

1. One `main.py` invocation initializes the fixture tenant/binding, creates
   work/run/attempt/ledger/mapping/checkpoint records, and exports all fixture
   invoices.
2. The worker creates exactly one successor page work item/run while source
   pages remain, then stops after the final page.
3. A nonterminal retryable page does not create a successor and does not
   advance the checkpoint.
4. Re-running the local main command does not duplicate a target export and
   retains durable idempotent state.
5. The existing lifecycle demonstration retains its retry, replay,
   permanent-failure, and reconciliation behavior using the shared path.

## Decisions

- Keep `sync_tenant()` temporarily only for its retry delay helpers or remove
  its direct orchestration in a follow-up cleanup. The command entry point
  must not call it.
- Bootstrap the existing fixture tenant/binding in `main.py` to preserve the
  current command's no-setup behavior. A real deployment would provision
  bindings outside the runner.
- Put next-page scheduling in the worker because only the worker knows whether
  the just-processed source page has a next cursor and was terminalized.
- Do not schedule from `SchedulerService.plan_once()` repeatedly during one
  drain: its scope is cron-like discovery of eligible bindings, not page
  continuation.

## Limitations

This remains a fixture/fake-connector local runner. It does not configure real
connector credentials, implement a process lease or queue visibility timeout,
or provide a daemon/cron trigger. SQLite remains appropriate only for the
exercise's single-writer scale.
