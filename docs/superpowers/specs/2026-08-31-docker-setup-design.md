# Design: Dockerfile and Docker Compose Setup

## Overview
Provide containerized execution for `invoice_sync` using Docker and Docker Compose. The setup packages the Python application with its lockfile-pinned dependencies (`uv.lock`), creates an isolated non-root runtime environment, persists SQLite sync state using a Docker volume, and provides explicit execution targets for both the main sync runner and the pytest test suite.

## Components

### 1. `.dockerignore`
Excludes local environment artifacts, caches, and unnecessary files from the build context:
- `.venv`
- `__pycache__` and `*.py[cod]`
- `.pytest_cache`
- `.idea` and `.vscode`
- `*.db`, `*.sqlite3`
- `.git`

### 2. `Dockerfile`
- **Base image**: `python:3.12-slim`
- **Builder utility**: Copy `uv` from `ghcr.io/astral-sh/uv:latest` to `/bin/uv`.
- **Environment**:
  - `UV_COMPILE_BYTECODE=1`
  - `UV_LINK_MODE=copy`
  - `PYTHONUNBUFFERED=1`
  - `PATH="/app/.venv/bin:$PATH"`
  - `SYNC_DB_PATH="/app/data/sync.db"`
- **Dependency installation layer**:
  - Copy `pyproject.toml` and `uv.lock`.
  - Run `uv sync --frozen --no-install-project --extra test`.
- **Application source layer**:
  - Copy application files: `main.py`, `invoice_sync/`, `fixtures/`, `tests/`.
  - Run `uv sync --frozen --extra test` to complete project installation.
- **Security & User**:
  - Create group and user `appuser` (UID/GID 10001).
  - Create directory `/app/data` with ownership `appuser:appuser`.
  - Switch to user `appuser`.
- **Workdir**: `/app`
- **Entrypoint / Default command**: `["python", "main.py"]`

### 3. `docker-compose.yml`
- **Version**: Compose specification
- **Services**:
  - `app`:
    - `build: .`
    - `command: ["python", "main.py"]`
    - `environment:`
      - `SYNC_DB_PATH: /app/data/sync.db`
    - `volumes:`
      - `sync_data:/app/data`
  - `test`:
    - `build: .`
    - `command: ["pytest", "-q"]`
    - `environment:`
      - `SYNC_DB_PATH: /tmp/test_sync.db`
- **Volumes**:
  - `sync_data`: Named volume for durable SQLite database storage across container restarts.

### 4. `README.md`
Add a dedicated "Docker" section describing:
- Building and running the sync service: `docker compose run --rm app` or `docker compose up`
- Running test suite inside container: `docker compose run --rm test`
- Inspecting persistent volume and resetting state.

## Verification
1. Build container image with Docker.
2. Run `docker compose run --rm app` and verify fresh run outputs `scheduled=1 processed=3 exported=3`.
3. Run `docker compose run --rm app` second time with persistent volume and verify `scheduled=0 processed=0 exported=0`.
4. Run `docker compose run --rm test` and verify all 78 tests pass.
