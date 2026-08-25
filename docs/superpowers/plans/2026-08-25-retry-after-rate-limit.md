# Retry-After and HTTP 429 Retry Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Add explicit HTTP 429 and `Retry-After` handling to both invoice synchronization paths and document the behavior.

**Architecture:** Connectors raise a shared `RateLimitSyncError` containing the status code and raw `Retry-After` value. A reusable retry-delay parser converts seconds or HTTP-date values into a delay; invalid or expired values use the existing exponential jittered backoff. Both `sync_tenant` and `WorkerService` call the same policy helper.

**Tech Stack:** Python 3.10+, Pydantic, pytest, standard-library `email.utils` and `datetime`.

---

### Task 1: Add rate-limit error and retry-delay policy

**Files:**
- Modify: `invoice_sync/domain/errors.py`
- Modify: `invoice_sync/services/sync.py`
- Test: `tests/test_sync.py`

- [ ] **Step 1: Write failing tests for `Retry-After` parsing**

Add tests covering integer seconds, HTTP-date values, invalid values, and past dates. Use an injected `now` value so date tests are deterministic:

```python
from datetime import datetime, timezone

from invoice_sync.services.sync import parse_retry_after


def test_parse_retry_after_accepts_seconds():
    assert parse_retry_after("30", now=datetime(2026, 1, 1, tzinfo=timezone.utc)) == 30.0


def test_parse_retry_after_accepts_http_date():
    now = datetime(2026, 1, 1, 12, 0, tzinfo=timezone.utc)
    assert parse_retry_after("Thu, 01 Jan 2026 12:00:30 GMT", now=now) == 30.0


def test_parse_retry_after_returns_none_for_invalid_or_expired_values():
    now = datetime(2026, 1, 1, 12, 0, tzinfo=timezone.utc)
    assert parse_retry_after("not-a-delay", now=now) is None
    assert parse_retry_after("Thu, 01 Jan 2026 11:59:59 GMT", now=now) is None
```

Also test `retry_delay_for_error` directly with a `RateLimitSyncError` and a fixed `now`, proving a valid server delay wins over local backoff and an invalid header uses local backoff.

- [ ] **Step 2: Run the focused tests and verify they fail**

Run:

```bash
uv run pytest tests/test_sync.py -q
```

Expected: collection or assertion failure because `parse_retry_after` does not exist.

- [ ] **Step 3: Add the structured rate-limit exception**

In `invoice_sync/domain/errors.py`, add:

```python
class RateLimitSyncError(RetryableSyncError):
    """Signal HTTP rate limiting so retry policy can honor server-provided delay guidance."""

    def __init__(self, message: str, *, status_code: int = 429, retry_after: str | None = None):
        """Store status and Retry-After metadata so orchestration can choose a safe retry delay."""
        super().__init__(message)
        self.status_code = status_code
        self.retry_after = retry_after
```

- [ ] **Step 4: Implement the shared parser and delay selector**

In `invoice_sync/services/sync.py`, import `datetime`, `timezone`, and `parsedate_to_datetime`, and import `RateLimitSyncError` alongside `RetryableSyncError`, then add:

```python
def parse_retry_after(value: str | None, *, now: datetime | None = None) -> float | None:
    """Parse Retry-After seconds or HTTP-date into a non-negative delay, returning None when unusable."""
    if value is None:
        return None
    raw_value = value.strip()
    try:
        delay = float(raw_value)
        return delay if delay >= 0 else None
    except ValueError:
        pass

    try:
        retry_at = parsedate_to_datetime(raw_value)
    except (TypeError, ValueError, OverflowError):
        return None
    if retry_at.tzinfo is None:
        retry_at = retry_at.replace(tzinfo=timezone.utc)
    current_time = now or datetime.now(timezone.utc)
    delay = (retry_at - current_time).total_seconds()
    return delay if delay > 0 else None


def retry_delay_for_error(
    error: RetryableSyncError,
    *,
    attempt_index: int,
    base_delay_seconds: float,
    jitter_ratio: float,
    random_value: float,
    now: datetime | None = None,
) -> float:
    """Choose server-provided rate-limit delay or normal backoff so retries respect target guidance."""
    if isinstance(error, RateLimitSyncError):
        retry_after = parse_retry_after(error.retry_after, now=now)
        if retry_after is not None:
            return retry_after
    return calculate_retry_delay(
        attempt_index=attempt_index,
        base_delay_seconds=base_delay_seconds,
        jitter_ratio=jitter_ratio,
        random_value=random_value,
    )
```

- [ ] **Step 5: Update the basic sync retry loop**

Change `_export_with_retry` to catch `RateLimitSyncError` through the existing `RetryableSyncError` branch and call `retry_delay_for_error` instead of directly calling `calculate_retry_delay`. Preserve the existing three-attempt limit and re-raise the final error.

- [ ] **Step 6: Run focused tests and commit**

Run:

```bash
uv run pytest tests/test_sync.py -q
```

Expected: all sync tests pass.

Commit:

```bash
git add invoice_sync/domain/errors.py invoice_sync/services/sync.py tests/test_sync.py
git commit -m "feat: support Retry-After rate-limit delays" -m "Co-authored-by: Copilot <223556219+Copilot@users.noreply.github.com>"
```

### Task 2: Apply the policy to worker retries

**Files:**
- Modify: `invoice_sync/services/worker.py`
- Test: `tests/test_worker.py`

- [ ] **Step 1: Write failing worker tests**

Add a target fake beside the existing worker test fakes that raises `RateLimitSyncError` once and records calls. Assert that the injected `sleep_fn` receives the server delay:

```python
def test_worker_honors_rate_limit_retry_after_seconds(tmp_path):
    """Prove worker retries wait for the server-provided seconds delay before exporting."""
    sleeps = []
    target = RateLimitedTarget(retry_after="7")
    worker = make_worker(tmp_path, target=target, sleep_fn=sleeps.append)

    assert worker.process_next() is True
    assert sleeps == [7.0]
    assert target.calls == 2
```

Add a worker fallback test asserting malformed `Retry-After` uses the configured exponential delay. Cover HTTP-date parsing through the deterministic `retry_delay_for_error` test from Task 1, avoiding wall-clock timing in worker integration tests.

- [ ] **Step 2: Run worker tests and verify the new tests fail**

Run:

```bash
uv run pytest tests/test_worker.py -q
```

Expected: the rate-limit tests fail because worker retries currently use only exponential backoff.

- [ ] **Step 3: Update worker retry handling**

Import `RateLimitSyncError` and `retry_delay_for_error`. In the `except RetryableSyncError` branch of `_process_invoice`, replace the direct `calculate_retry_delay(...)` call with:

```python
delay = retry_delay_for_error(
    error,
    attempt_index=attempt,
    base_delay_seconds=self.base_backoff_seconds,
    jitter_ratio=self.jitter_ratio,
    random_value=self.random_fn(),
)
```

Keep the existing terminal retryable transition, metrics, structured log, and attempt count unchanged.

- [ ] **Step 4: Run worker and full tests**

Run:

```bash
uv run pytest tests/test_worker.py tests/test_sync.py -q
uv run pytest -q
```

Expected: all tests pass.

- [ ] **Step 5: Commit worker integration**

```bash
git add invoice_sync/services/worker.py tests/test_worker.py
git commit -m "feat: honor Retry-After in worker retries" -m "Co-authored-by: Copilot <223556219+Copilot@users.noreply.github.com>"
```

### Task 3: Update documentation and verify the deliverable

**Files:**
- Modify: `README.md`
- Modify: `docs/decision-record.md`
- Test: existing test suite

- [ ] **Step 1: Update README**

Document that connectors should raise `RateLimitSyncError` for HTTP 429 responses, include both accepted `Retry-After` formats, explain fallback to exponential jittered backoff, and state that retry limits still apply. Update the outdated “What this slice covers” and “What is intentionally not covered” sections to reflect the scheduler, worker, Ops API, reconciliation, and telemetry now present.

- [ ] **Step 2: Update the decision record**

Add the rate-limit choice under trade-offs/operational behavior:

- HTTP-date and seconds-based `Retry-After` values are supported.
- Valid server delays take precedence over local backoff.
- Invalid or expired values use local exponential jittered backoff.
- Exhausted attempts remain retryable and visible through telemetry.

Remove or revise limitations that claim background workers, queues, or reconciliation are absent when the current code provides worker/scheduler and Ops reconciliation components. Keep limitations that remain true, such as SQLite scale and unauthenticated Ops controls.

- [ ] **Step 3: Run final verification**

Run:

```bash
uv run pytest -q
```

Expected: all tests pass with zero failures.

- [ ] **Step 4: Inspect the final diff**

Run:

```bash
git diff --check
git status --short
```

Confirm only the intended implementation, tests, and documentation files are changed.
