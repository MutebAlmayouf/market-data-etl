# market-data-etl

Pulls market data, checks it, and loads it into ClickHouse.

- **US stocks:** end-of-day bars from Massive (in progress)
- **Crypto:** closed 1-minute Binance spot bars (real-time WebSocket, missed minutes filled from REST) → `market_data.crypto_bars_1m`

## Setup

```bash
cp .env.example .env        # then fill in the values
docker compose up -d        # ClickHouse on 127.0.0.1; sql/ runs on first start only
uv sync
uv run pre-commit install
```

Settings are `MARKET_DATA_ETL_*` environment variables, read from the environment or from `.env`
(see `.env.example`). Docker Compose reads the same `.env` to create the ClickHouse user.

## Run

```bash
uv run market-data-etl --help
uv run market-data-etl stream-crypto
```

## Checks

```bash
uv run ruff check . && uv run ruff format --check . && uv run mypy && uv run pytest
```

## License

MIT
