FROM ghcr.io/astral-sh/uv:0.13.15 AS uv
FROM python:3.12-slim
RUN apt-get update && DEBIAN_FRONTEND=noninteractive apt-get -y upgrade && rm -rf /var/lib/apt/lists/*
COPY --from=uv /uv /usr/local/bin/uv
WORKDIR /app
ENV UV_PYTHON_DOWNLOADS=never PYTHONPATH=/app/src PATH="/app/.venv/bin:$PATH"
COPY pyproject.toml uv.lock .python-version ./
RUN uv sync --frozen --no-install-project
COPY src src
COPY tests tests
COPY scripts scripts
COPY migrations migrations
COPY alembic.ini ./
USER 10001
CMD ["uvicorn","llm_gateway.api:app","--host","0.0.0.0","--no-access-log"]
