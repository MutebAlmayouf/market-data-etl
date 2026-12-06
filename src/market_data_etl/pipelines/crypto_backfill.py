"""Load all available 1-minute history for each symbol into crypto_bars_1m.

1. Bulk files from data.binance.vision: monthly zips for finished months, daily zips
   after that (and for last month too, while its monthly zip isn't published yet).
2. REST for the last few days, which also covers a daily zip not published yet.

Some old zips have bars that don't start on the minute (BTC and ETH, Dec 2017 to Feb 2018,
shifted by 14-20 s). Those bars are dropped and their days fetched from REST instead, so the
table keeps exactly one row per minute.

Every loaded file is recorded in crypto_backfill_files, so rerunning after a crash or
Ctrl+C skips what is done. Loading something twice is harmless anyway: the table keeps
one row per (symbol, minute).

Run: uv run market-data-etl backfill-crypto
"""

import asyncio
import logging
from collections import deque
from datetime import UTC, date, datetime, timedelta
from pathlib import Path

import httpx
from clickhouse_connect.driver.client import Client

from market_data_etl.config import Settings
from market_data_etl.pipelines.crypto_stream import insert_rows
from market_data_etl.sources.binance.files import (
    BulkFile,
    NotPublished,
    daily_files,
    fetch_verified,
    month_start,
    next_month,
    plan_files,
    read_bars,
)
from market_data_etl.sources.binance.parsing import BarRow
from market_data_etl.sources.binance.rest import (
    closed_bar_pages,
    first_trading_day,
    one_day_of_bars,
)
from market_data_etl.store.clickhouse import get_client
from market_data_etl.store.crypto_bars import insert_bars, loaded_files, record_loaded_file

logger = logging.getLogger(__name__)

EARLIEST_START = date(2017, 8, 1)  # Binance spot bulk data begins in August 2017
INSERT_CHUNK_ROWS = 100_000
REST_TAIL_DAYS = 3  # today, plus any daily file not published yet


def split_off_minute_bars(rows: list[BarRow]) -> tuple[list[BarRow], list[date]]:
    """(bars that start on the minute, days that had bars which don't, to refetch)."""
    on_minute = [row for row in rows if row[1].second == 0 and row[1].microsecond == 0]
    off_days = sorted({row[1].date() for row in rows if row[1].second or row[1].microsecond})
    return on_minute, off_days


def load_bulk_files(
    client: Client,
    http: httpx.Client,
    symbol: str,
    start: date,
    today: date,
    raw_dir: Path,
) -> int:
    """Load every bulk file from start to yesterday not loaded before. Returns rows."""
    already_loaded = loaded_files(client, symbol)
    last_month = month_start(month_start(today) - timedelta(days=1))
    queue: deque[BulkFile] = deque(plan_files(symbol, start, today))
    total = 0
    while queue:
        file = queue.popleft()
        if file.name in already_loaded:
            continue
        try:
            path, checksum = fetch_verified(http, file, raw_dir)
        except NotPublished:
            if file.kind == "monthly" and file.period == last_month.strftime("%Y-%m"):
                # Last month's zip appears a few days into this month; use its days instead.
                first = max(last_month, start)
                queue.extendleft(reversed(daily_files(symbol, first, next_month(last_month))))
            else:
                logger.debug("%s: not published (not listed yet?)", file.name)
            continue

        rows, off_days = split_off_minute_bars(read_bars(path, symbol))
        for begin in range(0, len(rows), INSERT_CHUNK_ROWS):
            insert_bars(client, rows[begin : begin + INSERT_CHUNK_ROWS])
        if off_days:
            logger.warning(
                "%s: bars not on the minute; fetching %d days from REST", file.name, len(off_days)
            )
            for day in off_days:  # inserted later, so these replace the file's rows
                insert_bars(client, one_day_of_bars(http, symbol, day))
        record_loaded_file(client, symbol, file.name, checksum, len(rows))
        total += len(rows)
        logger.info("%s: loaded %s (%d bars)", symbol, file.name, len(rows))
    return total


async def load_rest_tail(client: Client, symbol: str, today: date) -> int:
    """Insert closed bars from REST_TAIL_DAYS ago up to now. Returns rows."""
    start = datetime.combine(today - timedelta(days=REST_TAIL_DAYS - 1), datetime.min.time(), UTC)
    filled = 0
    async with httpx.AsyncClient(timeout=30) as http:
        async for page in closed_bar_pages(http, symbol, int(start.timestamp() * 1000)):
            await insert_rows(client, page)
            filled += len(page)
    return filled


def run(settings: Settings, symbols: list[str], start: date) -> dict[str, int]:
    """Backfill each symbol. Returns rows loaded per symbol (0 = already complete)."""
    today = datetime.now(UTC).date()
    start = max(start, EARLIEST_START)
    bulk_dir = settings.raw_dir / "binance" / "klines_1m"
    client = get_client(settings)
    loaded: dict[str, int] = {}
    try:
        with httpx.Client(timeout=60, follow_redirects=True) as http:
            for symbol in symbols:
                listed = first_trading_day(http, symbol)
                if listed is None:
                    logger.warning("%s: Binance has no bars for this symbol, skipped", symbol)
                    continue
                # Start at the listing day, so months before it aren't requested (404) every run.
                symbol_start = max(start, listed)
                logger.info("%s: backfilling from %s", symbol, symbol_start)
                rows = load_bulk_files(client, http, symbol, symbol_start, today, bulk_dir)
                rows += asyncio.run(load_rest_tail(client, symbol, today))
                loaded[symbol] = rows
                logger.info("%s: done, %d bars loaded", symbol, rows)
    finally:
        client.close()
    return loaded
