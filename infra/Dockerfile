# TraceVault app image: ingestion gateway, committer and operator CLI (Full mode).
# Build context is the repo root: docker build -f infra/Dockerfile .
FROM python:3.12-slim

COPY --from=ghcr.io/astral-sh/uv:0.13.13 /uv /usr/local/bin/uv

ENV UV_COMPILE_BYTECODE=1 \
    UV_LINK_MODE=copy \
    UV_PYTHON_DOWNLOADS=never \
    UV_PROJECT_ENVIRONMENT=/opt/venv \
    PATH=/opt/venv/bin:$PATH \
    PYTHONUNBUFFERED=1

WORKDIR /app
# Dependencies first (cached layer), then the workspace sources.
COPY pyproject.toml uv.lock ./
COPY packages ./packages
RUN uv sync --locked --no-default-groups --no-dev --package tracevault-ingestion --no-editable \
    && rm -rf /root/.cache

RUN useradd --system --uid 10001 tracevault
USER tracevault

EXPOSE 8000 9101
CMD ["uvicorn", "tracevault_ingest.app:app", "--host", "0.0.0.0", "--port", "8000"]
