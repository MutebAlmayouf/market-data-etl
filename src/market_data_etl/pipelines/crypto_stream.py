"""Stream closed 1-minute Binance spot bars into crypto_bars_1m, forever.

On every (re)connect, every minute missed since the newest stored bar is fetched from
REST first, however long the outage was (PC asleep, network down, container stopped).

Run:  uv run market-data-etl stream-crypto      (or the crypto-stream Docker service)
Stop: Ctrl+C / SIGINT. Rows still in memory are written before exit.
"""

import asyncio
import json
import logging
import time

import httpx
from clickhouse_connect.driver.client import Client
from clickhouse_connect.driver.exceptions import ClickHouseError
from websockets.asyncio.client import ClientConnection, connect
from websockets.exceptions import WebSocketException

from market_data_etl.config import Settings
from market_data_etl.sources.binance.parsing import BarRow, kline_message_to_row
from market_data_etl.sources.binance.rest import ONE_MINUTE_MS, closed_bar_pages
from market_data_etl.store.clickhouse import get_client
from market_data_etl.store.crypto_bars import insert_bars, latest_open_time_ms

logger = logging.getLogger(__name__)

STREAM_BASE_URL = "wss://data-stream.binance.vision/stream?streams="
BATCH_SIZE = 1000  # flush when this many rows are waiting...
FLUSH_INTERVAL_SECONDS = 1.0  # ...or when the oldest waiting row is this old
MAX_BACKOFF_SECONDS = 60
STATS_INTERVAL_SECONDS = 60


def stream_url(symbols: list[str]) -> str:
    return STREAM_BASE_URL + "/".join(f"{symbol.lower()}@kline_1m" for symbol in symbols)


class RowBuffer:
    """Holds rows in memory and decides when they should be written.

    A flush is due when the buffer is full, or when its oldest row has waited
    FLUSH_INTERVAL_SECONDS. Times are passed in (`now`) so tests can control them.
    """

    def __init__(
        self,
        batch_size: int = BATCH_SIZE,
        flush_interval_seconds: float = FLUSH_INTERVAL_SECONDS,
    ) -> None:
        self.batch_size = batch_size
        self.flush_interval_seconds = flush_interval_seconds
        self.rows: list[BarRow] = []
        self._oldest_row_at: float | None = None

    def add(self, row: BarRow, now: float) -> None:
        if not self.rows:
            self._oldest_row_at = now
        self.rows.append(row)

    def is_flush_due(self, now: float) -> bool:
        if not self.rows or self._oldest_row_at is None:
            return False
        is_full = len(self.rows) >= self.batch_size
        is_old = now - self._oldest_row_at >= self.flush_interval_seconds
        return is_full or is_old

    def take_all(self) -> list[BarRow]:
        """Empty the buffer and return what was in it."""
        rows, self.rows = self.rows, []
        self._oldest_row_at = None
        return rows

    def put_back(self, rows: list[BarRow], now: float) -> None:
        """Return rows that failed to insert, ahead of any newer rows."""
        if rows:
            self.rows[:0] = rows
            self._oldest_row_at = now


async def insert_rows(client: Client, rows: list[BarRow]) -> None:
    # client.insert blocks; run it in a thread so websocket pings keep flowing.
    await asyncio.to_thread(insert_bars, client, rows)


async def flush(client: Client, buffer: RowBuffer) -> int:
    """Insert everything in the buffer. Returns rows written (0 on failure)."""
    rows = buffer.take_all()
    if not rows:
        return 0
    try:
        await insert_rows(client, rows)
    except ClickHouseError:
        logger.exception("Insert of %d rows failed; will retry on next flush", len(rows))
        buffer.put_back(rows, time.monotonic())
        return 0
    return len(rows)


async def fill_gap(http: httpx.AsyncClient, client: Client, symbol: str) -> int:
    """Insert every closed bar after the newest stored one, page by page. Returns rows."""
    latest_ms = await asyncio.to_thread(latest_open_time_ms, client, symbol)
    start_ms = None if latest_ms is None else latest_ms + ONE_MINUTE_MS
    filled = 0
    async for page in closed_bar_pages(http, symbol, start_ms):
        await insert_rows(client, page)  # page by page: progress survives a crash
        filled += len(page)
    return filled


async def fill_all_gaps(http: httpx.AsyncClient, client: Client, symbols: list[str]) -> None:
    for symbol in symbols:
        try:
            filled = await fill_gap(http, client, symbol)
        except httpx.HTTPError, ClickHouseError:
            # Don't block the live stream on a failed gap fill; the next reconnect retries.
            logger.exception("%s: gap fill failed", symbol)
            continue
        if filled:
            logger.info("%s: filled %d missed bars from REST", symbol, filled)


async def read_bars(socket: ClientConnection, client: Client, buffer: RowBuffer) -> None:
    """Read bars until the connection drops (which raises)."""
    inserted_since_report = 0
    last_report = time.monotonic()
    while True:
        try:
            # Wake up at least every flush interval, even if no message arrives,
            # so rows never wait in memory longer than that.
            raw = await asyncio.wait_for(socket.recv(), timeout=FLUSH_INTERVAL_SECONDS)
        except TimeoutError:
            raw = None

        now = time.monotonic()
        if raw is not None:
            row = kline_message_to_row(json.loads(raw))
            if row is not None:
                buffer.add(row, now)

        if buffer.is_flush_due(now):
            inserted_since_report += await flush(client, buffer)

        if now - last_report >= STATS_INTERVAL_SECONDS:
            logger.info(
                "Inserted %d bars in the last %ds", inserted_since_report, STATS_INTERVAL_SECONDS
            )
            inserted_since_report = 0
            last_report = now


async def stream_forever(client: Client, symbols: list[str]) -> None:
    """Keep a connection open forever, reconnecting with exponential backoff."""
    url = stream_url(symbols)
    buffer = RowBuffer()
    backoff_seconds = 1
    try:
        async with httpx.AsyncClient(timeout=10) as http:
            while True:
                try:
                    async with connect(url, ping_interval=20) as socket:
                        logger.info("Connected: %s", ", ".join(symbols))
                        backoff_seconds = 1
                        # Subscribed first, then fill: no minute can fall between the two.
                        # Overlap is fine; ReplacingMergeTree removes duplicates.
                        await fill_all_gaps(http, client, symbols)
                        await read_bars(socket, client, buffer)
                except (WebSocketException, OSError) as error:
                    # WebSocketException covers closes (Binance drops every connection
                    # after 24h) and bad handshakes; OSError covers network/DNS failures.
                    logger.warning("Stream lost (%s); reconnecting in %ds", error, backoff_seconds)
                await flush(client, buffer)
                await asyncio.sleep(backoff_seconds)
                backoff_seconds = min(backoff_seconds * 2, MAX_BACKOFF_SECONDS)
    finally:
        # Runs on Ctrl+C / SIGINT too. Plain (blocking) insert: the event loop is shutting down.
        rows = buffer.take_all()
        if rows:
            try:
                insert_bars(client, rows)
                logger.info("Wrote %d buffered bars before exit", len(rows))
            except ClickHouseError:
                logger.exception("Lost %d buffered bars on exit", len(rows))


def run(settings: Settings) -> None:
    """Entry point for `market-data-etl stream-crypto`. Runs until Ctrl+C."""
    client = get_client(settings)
    try:
        asyncio.run(stream_forever(client, settings.crypto_symbols))
    except KeyboardInterrupt:
        logger.info("Stopped by user")
    finally:
        client.close()
