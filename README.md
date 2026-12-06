# market-data-etl

Pulls market data, checks it, and loads it into ClickHouse.

- **Crypto:** every Binance spot trade (real-time WebSocket) → `market_data.crypto_trades`
- **US stocks:** end-of-day bars (coming next)

## Setup

```bash
cp .env.example .env        # then fill in the values
docker compose up -d        # ClickHouse; sql/ runs on first start only
uv sync
uv run pre-commit install
```

## Run

```bash
uv run --env-file .env python -m market_data_etl.crypto_market_data
```

## Checks

```bash
uv run ruff check . && uv run ruff format --check . && uv run mypy && uv run pytest
```
