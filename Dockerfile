FROM python:3.12-slim

COPY --from=ghcr.io/astral-sh/uv:latest /uv /bin/uv

RUN apt-get update \
    && apt-get install -y --no-install-recommends gosu \
    && rm -rf /var/lib/apt/lists/*

ENV UV_COMPILE_BYTECODE=1 \
    UV_LINK_MODE=copy \
    PYTHONUNBUFFERED=1 \
    PATH="/app/.venv/bin:$PATH" \
    SYNC_DB_PATH="/app/data/sync.db"

WORKDIR /app

COPY pyproject.toml uv.lock ./
RUN uv sync --frozen --no-install-project --extra test

COPY main.py ./
COPY demo_lifecycle.py ./
COPY invoice_sync/ ./invoice_sync/
COPY fixtures/ ./fixtures/
COPY tests/ ./tests/

RUN uv sync --frozen --extra test

RUN groupadd -g 10001 appgroup \
    && useradd -u 10001 -g appgroup -s /bin/sh -m appuser \
    && mkdir -p /app/data /app/.pytest_cache \
    && chown -R appuser:appgroup /app/data /app/.pytest_cache

COPY docker-entrypoint.sh /usr/local/bin/docker-entrypoint.sh
RUN chmod +x /usr/local/bin/docker-entrypoint.sh

ENTRYPOINT ["docker-entrypoint.sh"]

CMD ["python", "main.py"]