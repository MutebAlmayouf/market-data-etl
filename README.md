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
uv run market-data-etl backfill-crypto    # all history; rerun any time, it skips loaded files
uv run market-data-etl check-crypto --repair   # every day vs Binance's 1d bars; refetch bad days
uv run market-data-etl stream-crypto      # real-time bars in the foreground (Ctrl+C to stop)
uv run market-data-etl load-crypto-daily  # Binance's 1d bars for every USDT pair, dead or alive
```

`backfill-crypto` takes `--start 2024-01-01` and `--symbol BTCUSDT` (repeatable). Downloaded
zips are kept in `data/raw/binance/klines_1m/` (gitignored), each checked against its published
SHA-256.

Run `check-crypto --repair` after a backfill. The zips are not perfect: about 1% of days have a
truncated minute, and BTC/ETH bars from Dec 2017 to Feb 2018 are shifted off the minute (the
backfill refetches those from REST). The check compares every day with Binance's own 1d bar
and, with `--repair`, refetches the days that differ from REST. Binance also has real
maintenance gaps, so some days have fewer than 1440 minutes; those are listed, not failures.
`check-crypto` also takes `--symbol` (repeatable) for coins outside the configured list.

`load-crypto-daily` fills `crypto_bars_1d` with Binance's own daily bars for every USDT pair in
the bulk-file archive, including delisted ones (LUNA, FTT, ...), so research can rank coins by
volume at a past date without survivorship bias. About 700 symbols, a few minutes; reruns add
only new days. **Trap:** Binance reuses symbols. `LUNAUSDT` is the old LUNA until 2022-05-13
($0.00005), then nothing for 17 days, then the new LUNA from 2022-05-31 ($8.87). Treat a long
gap as the end of one coin and the start of another.

### Always on (Docker)

```bash
docker compose up -d --build              # ClickHouse + the crypto-stream service
docker compose logs -f crypto-stream
```

The `crypto-stream` container restarts on its own and fills the gap after the PC sleeps or
reboots. Set Docker Desktop to start when you sign in so it comes back after a restart.
`docker compose stop crypto-stream` flushes the buffered bars before it exits.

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
