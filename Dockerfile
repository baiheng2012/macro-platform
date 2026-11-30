FROM python:3.12-slim

# uv is copied from its official image: fast, reproducible installs
COPY --from=ghcr.io/astral-sh/uv:latest /uv /usr/local/bin/uv

WORKDIR /app

# Install dependencies first so Docker caches this layer until the lockfile changes
COPY pyproject.toml uv.lock ./
RUN uv sync --locked --no-dev --no-install-project

# Then copy the source code
COPY ingestion ./ingestion
COPY orchestration ./orchestration
COPY api ./api
COPY dashboard ./dashboard
COPY dbt_project ./dbt_project
COPY dagster_home/dagster.yaml ./dagster_home/dagster.yaml

ENV PATH="/app/.venv/bin:$PATH" \
    PYTHONUNBUFFERED=1 \
    DAGSTER_HOME=/app/dagster_home

# Fetch dbt packages at build time so containers start without network access to the hub
RUN cd dbt_project && dbt deps --profiles-dir .
