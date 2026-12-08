# Two images from one lockfile:
#   app (default target): every LabSense process (streamer, ingest, pipeline, training, scorer, serving, webhook),
#                         with client-only mlflow-skinny and prefect-client. The Prefect server runs from the
#                         official prefecthq/prefect image.
#   mlflow-server:        the MLflow tracking server only (dependency group `mlflow-server` in pyproject.toml).
FROM python:3.14.10-slim AS uv
COPY --from=ghcr.io/astral-sh/uv:0.13.13 /uv /bin/uv
ENV UV_COMPILE_BYTECODE=1 UV_LINK_MODE=copy UV_PYTHON_DOWNLOADS=0
WORKDIR /app

FROM uv AS app-deps
RUN --mount=type=cache,target=/root/.cache/uv \
    --mount=type=bind,source=uv.lock,target=uv.lock \
    --mount=type=bind,source=pyproject.toml,target=pyproject.toml \
    uv sync --locked --no-dev

FROM uv AS mlflow-deps
RUN --mount=type=cache,target=/root/.cache/uv \
    --mount=type=bind,source=uv.lock,target=uv.lock \
    --mount=type=bind,source=pyproject.toml,target=pyproject.toml \
    uv sync --locked --only-group mlflow-server

FROM python:3.14.10-slim AS runtime
RUN useradd --uid 10001 --no-create-home --shell /usr/sbin/nologin labsense
WORKDIR /app
ENV PATH=/app/.venv/bin:$PATH PYTHONUNBUFFERED=1 HOME=/tmp

FROM runtime AS mlflow-server
COPY --from=mlflow-deps /app/.venv .venv
USER 10001

FROM runtime AS app
COPY --from=app-deps /app/.venv .venv
COPY data/mote_locs.txt data/mote_locs.txt
COPY data/splits data/splits
COPY scenarios scenarios
COPY labsense labsense
USER 10001
