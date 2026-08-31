# Compose Persistent Data Directory Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Persist the container's SQLite data through a host `./data` directory, allowing SQLite to create `sync.db` reliably without a pre-existing file.

**Architecture:** The Compose `app` and `demo` services bind-mount `./data` to the container's existing writable `/app/data` directory. `SYNC_DB_PATH` remains `/app/data/sync.db`; Docker creates the host directory if needed and SQLite creates the database there. The test service retains its separate `/tmp/test_sync.db` path.

**Tech Stack:** Docker Compose, Docker bind mounts, SQLite, Python 3.12

---

## File Structure

| File | Responsibility |
|---|---|
| `docker-compose.yml` | Mount the persistent host data directory for application services. |
| `.gitignore` | Exclude generated SQLite data from Git. |
| `README.md` | Explain Docker data-directory behavior, reset procedure, and fixture workflow. |

### Task 1: Switch Compose Storage to a Data Directory

**Files:**
- Modify: `docker-compose.yml:2-17`
- Modify: `.gitignore:1-5`

- [ ] **Step 1: Write a failing Compose configuration check**

Run:

```bash
docker compose config
```

Expected before the change: the `app` and `demo` services each show an
individual-file bind mount from `${PROJECT_ROOT}/sync.db` to
`/app/data/sync.db`, which is the behavior being replaced.

- [ ] **Step 2: Replace individual-file bind mounts**

In `docker-compose.yml`, replace both service volume entries:

```yaml
      - ./sync.db:/app/data/sync.db
```

with:

```yaml
      - ./data:/app/data
```

The final file must retain the existing `app`, `demo`, and `test` services,
their commands, and their database environment variables:

```yaml
services:
  app:
    build: .
    command: ["python", "main.py"]
    environment:
      SYNC_DB_PATH: /app/data/sync.db
    volumes:
      - ./data:/app/data

  demo:
    build: .
    command: [ "python", "demo_lifecycle.py" ]
    environment:
      SYNC_DB_PATH: /app/data/sync.db
    volumes:
      - ./data:/app/data

  test:
    build: .
    command: ["pytest", "-q"]
    environment:
      SYNC_DB_PATH: /tmp/test_sync.db
```

- [ ] **Step 3: Ignore generated data directory**

In `.gitignore`, replace:

```gitignore
sync.db
```

with:

```gitignore
data/
```

The completed file must be:

```gitignore
__pycache__/
*.py[cod]
.venv/
.worktrees/
data/
```

- [ ] **Step 4: Validate the new Compose configuration**

Run:

```bash
docker compose config
```

Expected: `app` and `demo` both show a bind mount from
`${PROJECT_ROOT}/data` to `/app/data`; `test` has no volume mount and retains
`SYNC_DB_PATH: /tmp/test_sync.db`.

- [ ] **Step 5: Commit Compose storage configuration**

```bash
git add docker-compose.yml .gitignore
git commit -m "fix: persist sqlite data through host directory"
```

### Task 2: Update Docker Storage Documentation

**Files:**
- Modify: `README.md:46-95`

- [ ] **Step 1: Write a failing documentation assertion**

Run:

```bash
rg -n 'touch sync\.db|chmod 666 sync\.db|sync_data volume' README.md
```

Expected before the change: matches appear for the obsolete individual-file
setup instructions.

- [ ] **Step 2: Replace individual-file setup instructions**

Replace the Docker section's file-mount guidance with:

```markdown
The `app` and `demo` services bind-mount `./data` from the repo root into
`/app/data`. SQLite creates the persistent database at `./data/sync.db`;
no setup command is required before starting the service.
```

Replace the first-run description with:

```markdown
On first run, `./data/sync.db` is initialized on the host:
```

Replace the subsequent-run description with:

```markdown
Subsequent runs against the same database perform no duplicate work:
```

Update test isolation language to:

```markdown
Run test suite inside container (uses an isolated, ephemeral database path
and never touches `./data`):
```

Replace the reset block with:

```markdown
To reset the persisted database, remove the data directory:

```bash
rm -rf data
```
```

- [ ] **Step 3: Verify documentation no longer describes obsolete setup**

Run:

```bash
rg -n 'touch sync\.db|chmod 666 sync\.db|sync_data volume' README.md
```

Expected: no matches.

Run:

```bash
rg -n '\./data|data/sync\.db|rm -rf data' README.md
```

Expected: matches describe `./data`, `./data/sync.db`, and the directory reset
command.

- [ ] **Step 4: Commit documentation**

```bash
git add README.md
git commit -m "docs: describe persistent Docker data directory"
```

### Task 3: Verify Fresh and Persistent Container Runs

**Files:**
- No source changes expected.

- [ ] **Step 1: Remove stale storage and Compose resources**

Run:

```bash
docker compose down --remove-orphans
rm -rf data
rm -f sync.db
```

Expected: no `data/` directory and no root-level `sync.db` file remain before
the first application startup.

- [ ] **Step 2: Verify first application run creates a host database**

Run:

```bash
docker compose up -d app
sleep 1
docker compose logs app
file data/sync.db
```

Expected:

```text
scheduled=1 processed=3 exported=3
```

and `file data/sync.db` identifies a SQLite database.

- [ ] **Step 3: Verify persistent rerun avoids duplicate processing**

Run:

```bash
docker compose down
docker compose up -d app
sleep 1
docker compose logs app
```

Expected:

```text
scheduled=0 processed=0 exported=0
```

- [ ] **Step 4: Verify tests remain isolated**

Run:

```bash
docker compose run --rm test
```

Expected: the full pytest suite passes. `data/sync.db` remains the application
database and is not replaced by the test process.

- [ ] **Step 5: Clean up runtime resources**

Run:

```bash
docker compose down --remove-orphans
rm -rf data
```

Expected: Compose containers/networks are removed and no generated database is
left in the working tree.

