# MLflow server only; each service has its own Dockerfile under services/.
FROM python:3.14.10-slim AS build
COPY --from=ghcr.io/astral-sh/uv:0.13.13 /uv /bin/uv
ENV UV_COMPILE_BYTECODE=1 UV_LINK_MODE=copy UV_PYTHON_DOWNLOADS=0
WORKDIR /app
RUN --mount=type=cache,target=/root/.cache/uv \
    --mount=type=bind,source=uv.lock,target=uv.lock \
    --mount=type=bind,source=pyproject.toml,target=pyproject.toml \
    uv sync --frozen --only-group mlflow-server

FROM python:3.14.10-slim AS mlflow-server
RUN useradd --uid 10001 --no-create-home --shell /usr/sbin/nologin labsense
WORKDIR /app
ENV PATH=/app/.venv/bin:$PATH PYTHONUNBUFFERED=1 HOME=/tmp
COPY --from=build /app/.venv .venv
USER 10001
