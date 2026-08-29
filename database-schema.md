# Invoice Sync Database Schema

The current implementation uses SQLAlchemy models backed by SQLite. The
composite keys keep state tenant-scoped and prevent cross-tenant collisions.

```mermaid
erDiagram
    TENANTS {
        string id PK
        boolean is_active
    }

    INTEGRATION_BINDINGS {
        string tenant_id PK
        string source_system PK
        string target_system PK
        boolean is_active
        string config
    }

    SYNC_CHECKPOINTS {
        string tenant_id PK
        string source_system PK
        string target_system PK
        string cursor
        boolean is_source_exhausted
    }

    IDEMPOTENCY_LEDGER {
        string tenant_id PK
        string source_system PK
        string source_invoice_id PK
        string target_system PK
        string semantic_version PK
        string state
        string idempotency_key
        string target_record_id
        string reason
    }

    INVOICE_MAPPINGS {
        string tenant_id PK
        string source_system PK
        string source_invoice_id PK
        string target_system PK
        string target_record_id
        string idempotency_key
    }

    SYNC_RUNS {
        string tenant_id PK
        string source_system PK
        string target_system PK
        string run_id PK
        string status
    }

    SYNC_ATTEMPTS {
        string tenant_id PK
        string source_system PK
        string target_system PK
        string run_id PK, FK
        string attempt_id PK
        string status
    }

    RECONCILIATION_DRIFTS {
        string tenant_id PK
        string source_system PK
        string source_invoice_id PK
        string target_system PK
        string drift_type
        string status
    }

    WORK_ITEMS {
        string tenant_id PK
        string source_system PK
        string target_system PK
        string work_item_id PK
        string status
    }

    TENANTS ||--o{ INTEGRATION_BINDINGS : owns
    TENANTS ||--o{ SYNC_CHECKPOINTS : scopes
    TENANTS ||--o{ IDEMPOTENCY_LEDGER : scopes
    TENANTS ||--o{ INVOICE_MAPPINGS : scopes
    TENANTS ||--o{ SYNC_RUNS : scopes
    TENANTS ||--o{ SYNC_ATTEMPTS : scopes
    TENANTS ||--o{ RECONCILIATION_DRIFTS : scopes
    TENANTS ||--o{ WORK_ITEMS : scopes

    INTEGRATION_BINDINGS ||--o{ WORK_ITEMS : schedules
    SYNC_RUNS ||--o{ SYNC_ATTEMPTS : contains
    IDEMPOTENCY_LEDGER ||--o| INVOICE_MAPPINGS : produces
    IDEMPOTENCY_LEDGER ||--o{ RECONCILIATION_DRIFTS : informs
```

## Key constraints and invariants

- `idempotency_ledger` is uniquely identified by:

  ```text
  tenant_id, source_system, source_invoice_id,
  target_system, semantic_version
  ```

- `invoice_mappings` is uniquely identified by:

  ```text
  tenant_id, source_system, source_invoice_id, target_system
  ```

- `work_items` has a partial unique index over:

  ```text
  tenant_id, source_system, target_system
  ```

  for rows whose status is `pending` or `in_progress`.

- `sync_attempts` has a composite foreign key to `sync_runs`.
- Several tenant relationships are enforced by application-level composite
  keys rather than database foreign-key constraints in this exercise.
- A checkpoint advances only after the worker has fully terminalized the
  corresponding page. In that same operation, `is_source_exhausted` is set to
  `not has_more`.
- A source-aware scheduler skips a binding whose checkpoint records
  `is_source_exhausted = true`; it relies on persisted checkpoint state and
  does not probe the source.

## Ledger states

```text
claimed -> exported
        -> retryable
        -> permanent_failure
        -> verification_needed

retryable / verification_needed -> exported
retryable / verification_needed -> retryable
retryable / verification_needed -> permanent_failure
retryable / verification_needed -> verification_needed
```

`exported` and `permanent_failure` are terminal states.
