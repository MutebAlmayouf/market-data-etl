# market-data-etl

Pulls market data, checks it, and loads it into ClickHouse.

- **US stocks:** end-of-day bars from Massive (in progress)
- **Crypto:** closed 1-minute Binance spot bars (real-time WebSocket, missed minutes filled from REST) → `market_data.crypto_bars_1m`

## Setup

```bash
cp .env.example .env              # then fill in the values
docker compose up -d              # ClickHouse, reachable from this machine only
uv sync
uv run market-data-etl init-db    # create or update the tables; safe to repeat
uv run pre-commit install
```

Settings are `MARKET_DATA_ETL_*` environment variables, read from the environment or from `.env`
(see `.env.example`). Docker Compose reads the same `.env` to create the ClickHouse user.

## Run

```bash
uv run market-data-etl --help
uv run market-data-etl stream-crypto
```

## Schema changes

Tables are created by numbered files in `src/market_data_etl/sql/`, applied in order by `init-db`,
which records each file in `schema_migrations`.

- One statement per file, written to be safe to run twice (`CREATE TABLE IF NOT EXISTS`).
- Never edit a file that has already run: add the next number instead. `init-db` refuses to run
  if an applied file changed.

## Checks

```bash
uv run ruff check . && uv run ruff format --check . && uv run mypy && uv run pytest
uv run pytest -m integration      # needs ClickHouse running
```

## License

MIT
