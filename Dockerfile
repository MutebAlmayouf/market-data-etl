# Image for the long-running jobs (now: the crypto stream). Built by docker compose.
FROM python:3.14-slim

# uv binary, same minor version as local development.
COPY --from=ghcr.io/astral-sh/uv:0.13 /uv /usr/local/bin/uv

ENV UV_COMPILE_BYTECODE=1 \
    UV_LINK_MODE=copy \
    UV_PYTHON_DOWNLOADS=never \
    PYTHONUNBUFFERED=1

WORKDIR /app

# Dependencies first: this layer is reused until uv.lock changes.
COPY pyproject.toml uv.lock README.md LICENSE ./
RUN uv sync --locked --no-dev --no-install-project

# Then the code.
COPY src ./src
RUN uv sync --locked --no-dev

ENV PATH="/app/.venv/bin:$PATH"

# Not root: the stream needs no special rights.
RUN useradd --create-home etl
USER etl

CMD ["market-data-etl", "stream-crypto"]
