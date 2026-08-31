# Design: Compose Persistent Data Directory

## Overview

Replace the fragile single-file SQLite bind mount with a bind mount for the
SQLite parent directory. Docker Compose will mount the repository's `./data`
directory at `/app/data`; the service will continue to use
`/app/data/sync.db`.

## Components

### Docker Compose

The `app` and `demo` services will each mount `./data:/app/data`. Their
`SYNC_DB_PATH` value remains `/app/data/sync.db`, so SQLite creates and opens
the database within the mounted host directory without requiring a
pre-existing database file.

The `test` service remains unchanged and uses `/tmp/test_sync.db`; tests never
write to the persistent host directory.

### Repository Hygiene

The generated `data/` directory will be ignored by Git. The obsolete root
`sync.db` path will not be used or documented.

### Documentation

The Docker section of `README.md` will state that Compose creates or uses
`./data`, and that the durable database appears at `./data/sync.db`. It will
replace file-precreation and file-reset instructions with directory-oriented
reset instructions.

## Error Handling

Mounting a directory avoids Docker's file-versus-directory ambiguity. On a
fresh checkout, Compose can create `./data` and SQLite can create `sync.db`
within it. Container startup no longer depends on manually touching or
permission-changing an individual database file.

## Verification

1. Remove any existing `./data` directory and obsolete root `./sync.db`.
2. Run `docker compose up -d app`.
3. Confirm the service logs `scheduled=1 processed=3 exported=3`.
4. Confirm `./data/sync.db` exists on the host and is a SQLite database.
5. Restart the service and confirm no duplicate work is processed.
6. Run the container test service and confirm its database path remains
   isolated from `./data`.
