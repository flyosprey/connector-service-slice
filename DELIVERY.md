# Invoice Sync Exercise Delivery

## Implemented slice

This repository implements a tenant-scoped invoice-to-accounting
synchronization service using a fixture source, a fake accounting target, and
SQLite durable state.

`main.py` is the primary production-like local execution path. It initializes
the schema, bootstraps the fixture tenant and integration binding, constructs
the fixture source and fake target, schedules eligible work, and drains the
worker queue. The service flow is:

1. `SchedulerService` reads active tenant integration bindings and creates one
   pending work item per binding. A partial unique database index prevents
   duplicate pending or in-progress work for the same binding. It skips a
   binding when its persisted checkpoint records source exhaustion; planning
   does not fetch from the source.
2. `WorkerService` atomically claims a work item, reads its tenant-scoped
   checkpoint, and fetches one source cursor page through `SourceConnector`.
3. The worker rejects invoices whose tenant or source system does not match the
   work item. It records the result as a permanent failure rather than sending
   cross-scope data to a target.
4. `LedgerService` creates or retrieves an idempotency record keyed by
   `(tenant_id, source_system, source_invoice_id, target_system,
   semantic_version)`. The worker derives a deterministic target idempotency
   key from the same identity.
5. The target export is retried for typed temporary failures. It uses
   exponential jittered backoff and honors valid `Retry-After` values from
   rate-limited responses.
6. On success, the worker persists the target mapping and ledger transition in
   one database transaction. It advances the checkpoint and completes the work
   item only when every invoice on the page has reached a terminal outcome.
7. When a terminal page reports `has_more`, the worker rechecks tenant and
   binding activity and creates the next pending work item and sync run in the
   same durable flow.
8. It records runs and attempts and emits structured transition logs and
   in-memory metrics.

The schema provides all durable state used by `main.py`: tenants, integration
bindings, work items, sync runs, sync attempts, checkpoints with
source-exhaustion state, idempotency ledger entries, and invoice mappings. It
also stores reconciliation drift rows for the lifecycle demonstration. The
repository includes `sync_tenant()` as a lower-level direct helper, but
`main.py` does not use it. This slice is run as a local process and does not
expose a network service.

### Connector and platform boundaries

`SourceConnector` and `TargetConnector` are narrow protocols. A connector is
responsible for vendor authentication, pagination/API calls, and translating
vendor data or errors into the shared contract. The shared platform owns
normalization, tenant-scoped persistence, idempotency, retry policy, queue
orchestration, state transitions, observability, and reconciliation. This
keeps connector-specific variability out of the reliability-critical workflow.

## Wider design

```mermaid
flowchart LR
    S[Scheduler] --> Q[(Tenant-scoped work items)]
    Q --> W[Worker]
    W --> C[Read tenant checkpoint]
    C --> SC[Source connector]
    SC --> N[Normalized Invoice]
    N --> L[(Idempotency ledger)]
    L --> R[Retry policy]
    R --> TC[Target connector]
    TC --> R
    R --> P[(Mapping, run, attempt, checkpoint state)]
    P --> RC[Reconciliation service]
```

All mutable records include `tenant_id`, source system, and target system in
their identity or access path. This is the principal isolation boundary:
tenant A's cursor, ledger claim, mapping, work item, and run cannot be used
for tenant B. The worker advances durable progress only after each invoice in
the fetched page is safely terminalized. After a process failure, the stored
checkpoint resumes the source page and the ledger/mapping make already
completed exports safe to replay.

The ledger states are `claimed`, `retryable`, `verification_needed`,
`exported`, and `permanent_failure`. `exported` and `permanent_failure` are
terminal. `verification_needed` represents an ambiguous remote outcome (for
example, a timeout after the request may have reached the target); it must be
verified before an automatic resend.

The reconciliation service compares the durable source-to-target mapping and
ledger information within a tenant/source/target cursor window. It classifies
missing target records, mapping mismatches, source changes after export,
duplicates, and in-sync records. Persisted ledger, mapping, run/attempt, and
drift information support investigation through an internal operational
workflow.

## Running the solution

The project requires Python 3.10+ and uses `uv`.

```bash
# Install application and test dependencies.
uv sync --extra test

# Run the automated test suite.
uv run pytest -q

# Run the primary local scheduler/worker pipeline.
uv run python main.py
```

`main.py` uses `sync.db` by default. A fresh database processes the three
fixture pages and prints `scheduled=1 processed=3 exported=3`. Running it again
with the same database prints `scheduled=0 processed=0 exported=0` because the
durable checkpoint records that the source scan is exhausted.

```bash
SYNC_DB_PATH=./invoice-sync.db uv run python main.py
```

For a narrated review scenario covering retry recovery, an explicitly labelled
checkpoint reset and idempotent replay, permanent failure, durable run/attempt
records, and reconciliation:

```bash
uv run python demo_lifecycle.py
```

The lifecycle demonstration defaults to `demo-lifecycle.db` and is intended to
start with a fresh database.

## Decision record

### Important assumptions

- Python 3.10+, SQLite, and a single local process are sufficient for the
  exercise.
- A fixture source and fake target adequately demonstrate the shared service
  behavior without depending on external vendor credentials or APIs.
- A source invoice identity plus semantic version represents one export
  decision. A materially changed invoice must use a new semantic version (or
  equivalent source revision) to preserve the prior audit trail.
- Connector adapters will convert vendor failures into the defined retryable,
  permanent, rate-limit, or verification-needed error types.

### Important trade-offs

- **SQLite and SQLAlchemy:** SQLite provides inspectable durable local state
  with little setup; it deliberately trades away multi-writer throughput and
  managed database features. SQLAlchemy adds dependency weight but makes table
  identity, constraints, and future migration to a managed database clearer.
- **Ledger plus target idempotency key:** maintaining both introduces state and
  implementation work, but protects against retries and target-side duplicate
  behavior. The persisted mapping also gives operators a concrete source to
  target link.
- **One page per work item:** this bounds retries and checkpoint decisions,
  making recovery understandable. It has more scheduling overhead than a
  long-running tenant loop.
- **Typed error taxonomy:** explicit retryable, permanent, and ambiguous
  outcomes require connector discipline, but prevent unsafe generic retries.
- **Fixture and fake connectors:** this maximizes deterministic test coverage
  at the cost of real API compatibility testing.

### Alternatives considered

- **Connector-owned idempotency/retry logic:** would duplicate critical logic
  and lead to inconsistent behavior across vendors; the platform now owns it.
- **Multiple real connectors:** closer to production, but distracts from
  demonstrating the shared reliability boundaries in a small exercise.
- **Automatic replay of ambiguous exports:** rejected because the target may
  have received the original request; the safer current state is
  `verification_needed`.

### Known limitations

- Only a fixture source and fake target connector are implemented.
- No external source-change detection, target lookup, invoice-update,
  reversal/recreate, asynchronous target polling, or production credential
  management exists yet.
- Source progress is cursor-only. After a completed scan records source
  exhaustion, newly appended source records are not discovered automatically;
  this requires future source-change discovery to reopen or replace the
  exhausted scan.
- Metrics are process-local and logs are not shipped to a central service.
- SQLite is not suitable for horizontally scaled worker fleets.
- Connector schema versioning and contract compatibility checks are not yet
  implemented.

### Next production improvements

- Replace SQLite with a managed relational database and introduce schema
   migrations, durable queueing, leases, and dead-letter handling.
- Execute scoped replays through the queue, include target-side verification
   for ambiguous exports, and add target lookup before any resend.
- Add source/target production connectors with contract tests, pagination
   adapters, API version pinning, and asynchronous target-job polling.
- Persist OpenTelemetry metrics/traces and structured logs; alert on queue
   lag, retry growth, permanent failures, verification-needed records,
   checkpoint staleness, and reconciliation drift.
- Support changed invoices with source revisions plus vendor-specific update
   or reverse-and-recreate strategies while retaining historical mappings.

## AI and tool usage

GitHub Copilot CLI was used to inspect the goal, implementation, tests, and
existing project documentation. It accelerated source navigation, cross-checking the design against
the implementation, and organizing the requested material.
