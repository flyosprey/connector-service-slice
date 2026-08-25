# Retry-After and HTTP 429 Retry Design

## Goal

Make invoice export retries honor target rate-limit guidance while preserving the
existing retry behavior for ordinary transient failures.

## Design

Connectors will report rate limiting through a dedicated
`RateLimitSyncError`, carrying the HTTP status code and an optional raw
`Retry-After` header value. The shared error type keeps HTTP-specific metadata
available without coupling the sync service to a particular HTTP client.

The retry policy will parse `Retry-After` in both supported forms:

- integer or decimal seconds;
- an RFC 7231 HTTP-date.

Valid future dates and non-negative delays will be used as the next retry
delay. Invalid, missing, or already-expired values will fall back to the
existing exponential backoff with jitter. The retry-attempt limit remains
unchanged.

The same behavior will be applied to both the basic `sync_tenant` flow and the
worker service flow so both execution paths remain consistent.

## Testing

Tests will cover:

- 429 errors with seconds-based `Retry-After`;
- 429 errors with HTTP-date `Retry-After`;
- malformed and expired headers falling back to exponential backoff;
- retry exhaustion preserving the existing failure state;
- successful retry after a rate-limit response.

## Documentation

The README and decision record will describe:

- how connectors should expose 429/rate-limit responses;
- the two accepted `Retry-After` formats;
- fallback behavior for unusable headers;
- the fact that retry limits and operational observability still apply.
