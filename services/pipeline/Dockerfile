FROM python:3.14.10-slim AS build
COPY --from=ghcr.io/astral-sh/uv:0.13.13 /uv /bin/uv
ENV UV_COMPILE_BYTECODE=1 UV_LINK_MODE=copy UV_PYTHON_DOWNLOADS=0
WORKDIR /app
COPY pyproject.toml uv.lock ./
COPY libs/common libs/common
COPY services/training services/training
COPY services/pipeline services/pipeline
RUN --mount=type=cache,target=/root/.cache/uv \
    uv sync --package pipeline --frozen --no-dev --no-editable

FROM python:3.14.10-slim
RUN useradd --uid 10001 --no-create-home --shell /usr/sbin/nologin labsense
WORKDIR /app
ENV PATH=/app/.venv/bin:$PATH PYTHONUNBUFFERED=1 HOME=/tmp
COPY --from=build /app/.venv .venv
COPY data/mote_locs.txt data/mote_locs.txt
COPY data/splits data/splits
USER 10001
