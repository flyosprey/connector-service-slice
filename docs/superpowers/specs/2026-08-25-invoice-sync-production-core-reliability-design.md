# Invoice Sync Production Core Reliability Design

## Scope

This design upgrades the current exercise slice to a production-ready **core reliability** phase.
The target is:

- exactly-once export per `(tenant, source_system, source_invoice_id, target_system, semantic_version)`,
- safe resume and replay,
- operation at up to **10k tenants** and **1M invoices/day**,
- single-region deployment on one relational database.

Out of scope for this phase: multi-region active-active and full product analytics dashboards.

## Architecture

Use three bounded services:

1. **Ingestion Scheduler**
   - Plans tenant runs and assigns bounded work windows.
   - Applies tenant-level cadence and connector-level pacing policy.
2. **Sync Worker**
   - Fetches source invoices from checkpoint.
   - Normalizes and validates invoices.
   - Executes idempotency decision and target export.
   - Persists terminal outcomes and checkpoint updates.
3. **Ops API**
   - Trace lookup for a single invoice.
   - Replay endpoints for invoice or run window.
   - Reconciliation trigger and drift inspection.

All reliability state is centralized in a relational DB (Postgres in production).
Workers are stateless compute; correctness is enforced with DB constraints and transactional state transitions.

## Data Model

Core tables:

- `tenants` — tenant identity, isolation scope, integration settings, active flags.
- `integration_bindings` — source/target connector pairing per tenant plus secret references.
- `sync_checkpoints` — cursor/token and watermark per tenant connector pair.
- `idempotency_ledger` — one row per semantic export attempt key.
- `invoice_mappings` — source invoice ↔ target record mapping.
- `sync_runs` — run-level metadata and summary counters.
- `sync_attempts` — per-invoice attempt log for observability and replay diagnostics.
- `reconciliation_drifts` — source-vs-target mismatches detected by reconciliation jobs.

Critical uniqueness constraint:

- Unique key on `(tenant_id, source_system, source_invoice_id, target_system, semantic_version)` in `idempotency_ledger`.

This key is the hard barrier preventing duplicate exports under retry, replay, or worker race.

## End-to-End Flow

1. Scheduler enqueues a tenant work item with run context.
2. Worker reads checkpoint and fetches a source page/window.
3. Worker normalizes payloads into unified invoice model and validates required fields and invariants.
4. Worker computes deterministic idempotency key and checks ledger state.
5. If already finalized, worker skips export and records skip reason.
6. If not finalized, worker performs export through the target connector policy.
7. Worker records terminal result (success or final-failed), mapping row, and checkpoint advancement.
8. Worker emits structured metrics/logs with run and invoice correlation IDs.

Checkpoint advancement rule:

- Advance only after page items are terminal (`exported`, `skipped`, or `final_failed`), never on transient in-flight failure.

## Error Taxonomy and Retry Policy

### Retryable

- Network timeouts
- Target `429` rate limit
- Target `5xx`
- Temporary source unavailability

Policy:

- exponential backoff with jitter,
- per-connector max attempts,
- circuit-breaker style pause on sustained upstream failure.

### Permanent

- Validation/schema mismatch
- Non-retryable business rejection
- Credential/authorization errors that require operator action

Policy:

- mark terminal `final_failed`,
- no automatic retries,
- include explicit operator reason code.

### Ambiguous

- Timeout/disconnect after request may have reached target

Policy:

- mark `verification_needed`,
- resolve via target-side lookup by idempotency key/reference before deciding retry,
- transition to `exported` or retryable path based on verification result.

## Partial Failure and Replay Semantics

- Page processing is resumable: transient errors do not corrupt finalized rows.
- Replay uses the same deterministic idempotency key and cannot duplicate export because of ledger uniqueness.
- Invoice-level replay supports dry-run mode before mutation.
- Run-level replay reuses checkpoint windows with explicit operator confirmation for widened windows.

## Reconciliation

Reconciliation job compares:

- source invoices in a selected window,
- mapped/ledger terminal records in target state.

Drift classes:

- `missing_in_target`,
- `mapping_mismatch`,
- `stale_after_source_change`,
- `duplicate_detected`.

Each drift record includes recommended operator action (`replay`, `manual_review`, `ignore_with_reason`).

## Connector vs Shared Platform Boundaries

Connector responsibilities:

- API auth/session handling,
- source fetch and target export calls,
- connector-specific pagination and rate-limit signals,
- connector-specific status/error translation into shared taxonomy.

Shared platform responsibilities:

- idempotency ledger state machine,
- checkpoint semantics,
- retry policy orchestration,
- replay and reconciliation workflows,
- tenant isolation enforcement,
- metrics/logging/alerting.

## Tenant Isolation and Credential Handling

- Every mutable/read query is keyed by `tenant_id`.
- Work queue payload includes `tenant_id` and binding ID; worker never processes cross-tenant batches.
- Secrets are referenced by ID (external secret manager), not stored in sync state tables.
- Audit logs include tenant context for every state transition.

## Observability and Alerts

Minimum required metrics:

- export success/failure rate by connector and tenant cohort,
- duplicate-prevented count,
- retries by category,
- ambiguous outcomes count,
- queue lag and checkpoint lag,
- reconciliation drift counts by class.

Minimum required alerts:

- sustained failure-rate breach,
- backlog/lag growth beyond SLO threshold,
- retry storm,
- drift burst for a connector or tenant cohort.

## SLOs for This Phase

- Exactly-once violation rate: **0** tolerated.
- P95 invoice export latency under normal upstream conditions: target threshold defined per connector class.
- Recovery objective from transient outage: automatic retry convergence without operator intervention for retryable classes.

## Testing Strategy

1. Unit tests
   - normalization and validation invariants,
   - idempotency key generation,
   - retry classification.
2. Integration tests
   - transactional ledger/mapping/checkpoint behavior,
   - replay safety,
   - concurrent worker race on same invoice key.
3. Fault-injection tests
   - ambiguous post-send timeout,
   - sustained rate-limit responses,
   - source/target temporary outage windows.
4. Operator-path tests
   - trace endpoint fidelity,
   - dry-run replay correctness,
   - reconciliation drift classification.

## Migration Path from Current Code

1. Promote SQLite schema concepts into Postgres-backed ORM models.
2. Introduce explicit run and attempt tables plus ledger state machine.
3. Add queue-driven worker loop (scheduler + worker separation).
4. Add Ops API for trace/replay/reconciliation operations.
5. Add production observability and alerting.

## Trade-offs

- Single-region + one DB reduces complexity and speeds delivery, but defers geo-resilience.
- Strong exactly-once and explicit ambiguous-state handling add implementation overhead but prevent costly duplicate accounting exports.
- Keeping connector logic isolated limits cross-connector regression risk and simplifies onboarding of additional systems.

## Known Limitations in This Phase

- Not multi-region active-active.
- No full self-service operator UI (Ops API-first approach).
- Connector breadth remains limited until follow-up phases.

## Next Phase Candidates

- Scale-and-operations phase (autoscaling policy tuning, backlog shaping, cost controls).
- Security/compliance phase (policy hardening, RBAC expansion, audit export pipelines).
- Multi-region resilience phase.
