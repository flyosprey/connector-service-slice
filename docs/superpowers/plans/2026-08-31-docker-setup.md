# Dockerfile and Docker Compose Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Provide containerized execution for the invoice_sync service with Docker and Docker Compose, supporting persistent SQLite storage and on-demand test execution.

**Architecture:** A multi-layered Dockerfile using official `uv` binaries builds a clean, non-root runtime based on `python:3.12-slim`. Docker Compose defines an `app` service with a persistent SQLite data volume alongside a `test` service for running the test suite.

**Tech Stack:** Docker, Docker Compose, uv, Python 3.12, SQLite, Pytest

---

### Task 1: Create `.dockerignore`

**Files:**
- Create: `.dockerignore`

- [ ] **Step 1: Create the `.dockerignore` file**

```gitignore
.venv
__pycache__
*.py[cod]
*$py.class
*.so
.pytest_cache
.idea
.vscode
*.db
*.sqlite
*.sqlite3
.git
.gitignore
```

- [ ] **Step 2: Commit `.dockerignore`**

```bash
git add .dockerignore
git commit -m "chore: add .dockerignore file"
```

---

### Task 2: Create `Dockerfile`

**Files:**
- Create: `Dockerfile`

- [ ] **Step 1: Create `Dockerfile` with uv and non-root user**

```dockerfile
FROM python:3.12-slim

# Install uv binary from Astral's official image
COPY --from=ghcr.io/astral-sh/uv:latest /uv /bin/uv

# Set environment variables for uv and Python runtime
ENV UV_COMPILE_BYTECODE=1 \
    UV_LINK_MODE=copy \
    PYTHONUNBUFFERED=1 \
    PATH="/app/.venv/bin:$PATH" \
    SYNC_DB_PATH="/app/data/sync.db"

WORKDIR /app

# Install project dependencies first (for layer caching)
COPY pyproject.toml uv.lock ./
RUN uv sync --frozen --no-install-project --extra test

# Copy application source and test files
COPY main.py ./
COPY invoice_sync/ ./invoice_sync/
COPY fixtures/ ./fixtures/
COPY tests/ ./tests/

# Install the project itself into the virtual environment
RUN uv sync --frozen --extra test

# Set up non-root user and data volume directory
RUN groupadd -g 10001 appgroup && \
    useradd -u 10001 -g appgroup -s /bin/sh -m appuser && \
    mkdir -p /app/data && \
    chown -R appuser:appgroup /app/data

USER appuser

CMD ["python", "main.py"]
```

- [ ] **Step 2: Verify Dockerfile builds**

Run: `docker build -t invoice-sync:test .`
Expected: Successfully built image tagged `invoice-sync:test`

- [ ] **Step 3: Commit `Dockerfile`**

```bash
git add Dockerfile
git commit -m "feat: add Dockerfile using uv and non-root security"
```

---

### Task 3: Create `docker-compose.yml`

**Files:**
- Create: `docker-compose.yml`

- [ ] **Step 1: Create `docker-compose.yml` with `app` and `test` services**

```yaml
services:
  app:
    build: .
    command: ["python", "main.py"]
    environment:
      SYNC_DB_PATH: /app/data/sync.db
    volumes:
      - sync_data:/app/data

  test:
    build: .
    command: ["pytest", "-q"]
    environment:
      SYNC_DB_PATH: /tmp/test_sync.db

volumes:
  sync_data:
```

- [ ] **Step 2: Test compose config validation**

Run: `docker compose config`
Expected: Valid YAML output with `app` and `test` services defined.

- [ ] **Step 3: Commit `docker-compose.yml`**

```bash
git add docker-compose.yml
git commit -m "feat: add docker-compose configuration"
```

---

### Task 4: Update `README.md` Documentation and Validate Workflow

**Files:**
- Modify: `README.md`

- [ ] **Step 1: Add Docker section to `README.md`**

Add Docker usage instructions below "Run the local durable pipeline":

```markdown
## Docker

Build and run the sync pipeline:

```bash
docker compose run --rm app
```

On first run, the SQLite database is initialized inside the `sync_data` volume:
```text
scheduled=1 processed=3 exported=3
```

Subsequent runs against the same persisted volume perform no duplicate work:
```text
scheduled=0 processed=0 exported=0
```

Run test suite inside container:

```bash
docker compose run --rm test
```

To reset the persistent database:

```bash
docker compose down -v
```
```

- [ ] **Step 2: Run verification steps**

Run the following commands:
1. `docker compose down -v`
2. `docker compose run --rm app` (verify: `scheduled=1 processed=3 exported=3`)
3. `docker compose run --rm app` (verify: `scheduled=0 processed=0 exported=0`)
4. `docker compose run --rm test` (verify: `78 passed`)

- [ ] **Step 3: Commit `README.md`**

```bash
git add README.md
git commit -m "docs: add Docker and docker-compose instructions to README"
```
