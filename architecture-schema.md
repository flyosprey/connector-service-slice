# Invoice Sync Service Architecture

The local entry point uses the same scheduler/worker path as production-like
operation. `main.py` initializes the state store, bootstraps the fixture tenant
and integration binding, registers the fixture connectors, calls
`SchedulerService.plan_once()`, and drains `work_items` through
`WorkerService.process_next()`. The lower-level `sync_tenant()` helper remains
available but is not used by `main.py`.

```mermaid
flowchart LR
    subgraph Sources["External source systems"]
        SourceAPI["Source invoicing APIs"]
    end

    subgraph Service["Invoice Sync Service"]
        Main["main.py\nfixture bootstrap + queue runner"]
        Scheduler["SchedulerService"]
        Queue[("work_items")]
        Worker["WorkerService"]
        Domain["Models / normalization\nInvoice + Decimal totals"]
        Ledger["LedgerService\nidempotency state machine"]
        Retry["Retry policy\nbackoff + Retry-After"]
        Reconcile["ReconciliationService"]
        Telemetry["Telemetry\nmetrics + structured logs"]
    end

    subgraph Targets["External target systems"]
        TargetAPI["Target accounting APIs"]
    end

    DB[("SQLite / relational database")]

    Main -->|"bootstrap fixture integration"| DB
    Main -->|"plan_once()"| Scheduler
    Main -.->|"process_next() loop"| Worker
    Scheduler -->|"active tenant bindings"| Queue
    Queue -->|"claim pending work"| Worker
    SourceAPI -->|"fetch page using cursor"| Worker
    Worker -->|"normalize payload"| Domain
    Domain -->|"validated Invoice"| Worker
    Worker -->|"claim semantic key"| Ledger
    Ledger <-->|"ledger rows"| DB
    Worker -->|"export with idempotency key"| Retry
    Retry --> TargetAPI
    TargetAPI -->|"success / typed error"| Retry
    Retry --> Worker
    Worker -->|"mapping + checkpoint\ntransaction"| DB
    Worker -->|"transition events"| Telemetry
    Scheduler <-->|"bindings + work items"| DB
    Reconcile <-->|"ledger + mappings + drifts"| DB
```

## Main responsibilities

| Component            | Responsibility                                                                     |
|----------------------|------------------------------------------------------------------------------------|
| Source connector     | Vendor authentication, pagination, source response translation                     |
| Target connector     | Vendor export, target idempotency, target error translation                        |
| Models/normalization | Convert different source shapes into one immutable `Invoice`                       |
| Scheduler            | Enqueue one active work item per tenant integration binding                        |
| Worker               | Coordinate fetch, validation, ledger claim, export, persistence, and checkpointing |
| Ledger service       | Enforce idempotency keys and legal state transitions                               |
| Retry policy         | Retry temporary errors and honor valid `Retry-After` values                        |
| SQLite state store   | Persist checkpoints, mappings, ledger state, work, and audit data                  |
| Reconciliation       | Detect missing mappings, mismatches, stale states, and duplicates                  |
| Telemetry            | Emit transition counters and structured operational logs                           |

## Invoice data flow

```mermaid
sequenceDiagram
    participant S as Scheduler
    participant Q as Work Queue
    participant W as Worker
    participant DB as State Store
    participant SRC as Source Connector
    participant L as Ledger
    participant T as Target Connector

    S->>DB: Read active tenant bindings
    S->>Q: Create pending work item
    W->>Q: Atomically claim work item
    W->>DB: Read tenant checkpoint
    W->>SRC: Fetch invoice page(cursor)
    SRC-->>W: InvoiceBatch
    W->>W: Validate tenant/source scope
    W->>L: Claim semantic idempotency key
    L->>DB: Insert or retrieve ledger row
    W->>T: Export normalized invoice + idempotency key
    T-->>W: Exported record or typed error
    W->>L: Mark exported/retryable/final_failed/verification_needed
    W->>DB: Persist mapping and ledger transition
    W->>DB: Advance checkpoint after page terminalization
    W->>Q: Mark work item completed or pending
```

## Safety boundaries

- Tenant ID is part of every mutable state key.
- Duplicate prevention uses both the ledger and target idempotency key.
- A retryable or ambiguous invoice prevents page checkpoint advancement.
- Ambiguous post-send failures require verification before replay.
- Production deployment should add durable metrics, a managed relational
  database, and a durable queue.
