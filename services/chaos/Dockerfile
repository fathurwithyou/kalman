FROM python:3.14.10-slim AS build
COPY --from=ghcr.io/astral-sh/uv:0.13.13 /uv /bin/uv
ENV UV_COMPILE_BYTECODE=1 UV_LINK_MODE=copy UV_PYTHON_DOWNLOADS=0
WORKDIR /app
COPY pyproject.toml uv.lock ./
COPY libs/common libs/common
COPY services/chaos services/chaos
RUN --mount=type=cache,target=/root/.cache/uv \
    uv sync --package chaos --frozen --no-dev --no-editable && \
    .venv/bin/python -c "import duckdb; duckdb.execute(\"SET extension_directory='/app/.duckdb'; INSTALL httpfs\")"

FROM python:3.14.10-slim
RUN useradd --uid 10001 --no-create-home --shell /usr/sbin/nologin labsense
WORKDIR /app
ENV PATH=/app/.venv/bin:$PATH PYTHONUNBUFFERED=1 HOME=/tmp DUCKDB_EXTENSION_DIRECTORY=/app/.duckdb
COPY --from=build /app/.venv .venv
COPY --from=build /app/.duckdb .duckdb
COPY data/mote_locs.txt data/mote_locs.txt
USER 10001
