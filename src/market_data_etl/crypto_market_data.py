"""Stream closed 1-minute Binance spot bars for a few symbols into market_data.crypto_bars_1m.

On every (re)connect, missed minutes are filled from the REST API first.
Higher timeframes (5m, 15m, 4h, 1d) are built from these rows at query time.

Run:  uv run --env-file .env python -m market_data_etl.crypto_market_data
Stop: Ctrl+C (rows still in memory are written before exit).
"""

import asyncio
import json
import logging
import time
from datetime import UTC, datetime
from typing import Any

import httpx
from clickhouse_connect.driver.client import Client
from clickhouse_connect.driver.exceptions import ClickHouseError
from websockets.asyncio.client import ClientConnection, connect
from websockets.exceptions import WebSocketException

from market_data_etl.utils.clickhouse import get_client

logger = logging.getLogger(__name__)

SYMBOLS = ("BTCUSDT", "ETHUSDT", "NEARUSDT", "FETUSDT", "SOLUSDT", "XRPUSDT")
STREAM_URL = "wss://data-stream.binance.vision/stream?streams=" + "/".join(
    f"{symbol.lower()}@kline_1m" for symbol in SYMBOLS
)
# Market-data-only REST host: no API key, separate from the trading API.
KLINES_URL = "https://data-api.binance.vision/api/v3/klines"
REST_LIMIT = 1000  # Binance maximum bars per request

TABLE = "crypto_bars_1m"
# Same order as BarRow. ingested_at is filled by ClickHouse.
COLUMNS = (
    "symbol",
    "open_time",
    "open",
    "high",
    "low",
    "close",
    "volume",
    "quote_volume",
    "trade_count",
    "taker_buy_volume",
    "taker_buy_quote_volume",
)

BATCH_SIZE = 1000  # flush when this many rows are waiting...
FLUSH_INTERVAL_SECONDS = 1.0  # ...or when the oldest waiting row is this old
MAX_BACKOFF_SECONDS = 60
STATS_INTERVAL_SECONDS = 60
ONE_MINUTE_MS = 60_000

type BarRow = tuple[str, datetime, float, float, float, float, float, float, int, float, float]


def _bar_row(
    symbol: str,
    open_time_ms: int,
    open_: str,
    high: str,
    low: str,
    close: str,
    volume: str,
    quote_volume: str,
    trade_count: int,
    taker_buy_volume: str,
    taker_buy_quote_volume: str,
) -> BarRow:
    """Build a row from Binance's raw values (numbers arrive as strings)."""
    return (
        symbol,
        datetime.fromtimestamp(open_time_ms / 1000, tz=UTC),
        float(open_),
        float(high),
        float(low),
        float(close),
        float(volume),
        float(quote_volume),
        int(trade_count),
        float(taker_buy_volume),
        float(taker_buy_quote_volume),
    )


def kline_message_to_row(message: dict[str, Any]) -> BarRow | None:
    """Turn one combined-stream message into a row; None unless it is a *closed* bar.

    The stream also sends updates for the bar that is still open (every 1-2 s).
    Storing those would write half-finished bars, so they are skipped.
    """
    data = message.get("data", {})
    if data.get("e") != "kline":
        return None
    kline = data["k"]
    if kline["x"] is not True:  # x = "is this bar closed?"
        return None
    return _bar_row(
        symbol=kline["s"],
        open_time_ms=kline["t"],
        open_=kline["o"],
        high=kline["h"],
        low=kline["l"],
        close=kline["c"],
        volume=kline["v"],
        quote_volume=kline["q"],
        trade_count=kline["n"],
        taker_buy_volume=kline["V"],
        taker_buy_quote_volume=kline["Q"],
    )


def rest_kline_to_row(symbol: str, kline: list[Any]) -> BarRow:
    """Turn one REST kline array into a row.

    Array order: [open_time, open, high, low, close, volume, close_time,
                  quote_volume, trade_count, taker_buy_volume, taker_buy_quote_volume, ignore]
    """
    return _bar_row(
        symbol=symbol,
        open_time_ms=kline[0],
        open_=kline[1],
        high=kline[2],
        low=kline[3],
        close=kline[4],
        volume=kline[5],
        quote_volume=kline[7],
        trade_count=kline[8],
        taker_buy_volume=kline[9],
        taker_buy_quote_volume=kline[10],
    )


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
    await asyncio.to_thread(client.insert, TABLE, rows, column_names=COLUMNS)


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


def latest_open_time_ms(client: Client, symbol: str) -> int | None:
    """Open time (ms) of the newest stored bar for a symbol, or None if there is none."""
    result = client.query(
        f"SELECT toUnixTimestamp(maxOrNull(open_time)) FROM {TABLE} "
        "WHERE symbol = {symbol:String}",
        parameters={"symbol": symbol},
    )
    seconds = result.result_rows[0][0]
    return None if seconds is None else int(seconds) * 1000


async def fill_recent_gap(http: httpx.AsyncClient, client: Client, symbol: str) -> int:
    """Fetch closed bars missed since the newest stored one (up to REST_LIMIT). Returns rows."""
    params: dict[str, str | int] = {"symbol": symbol, "interval": "1m", "limit": REST_LIMIT}
    latest_ms = await asyncio.to_thread(latest_open_time_ms, client, symbol)
    if latest_ms is not None:
        params["startTime"] = latest_ms + ONE_MINUTE_MS
    # Without startTime Binance returns the newest REST_LIMIT bars: a first-run warm-up.

    response = await http.get(KLINES_URL, params=params)
    response.raise_for_status()
    klines: list[list[Any]] = response.json()

    now_ms = int(time.time() * 1000)
    closed = [kline for kline in klines if kline[6] < now_ms]  # index 6 = close_time
    if not closed:
        return 0
    await insert_rows(client, [rest_kline_to_row(symbol, kline) for kline in closed])
    if latest_ms is not None and len(klines) == REST_LIMIT:
        logger.warning(
            "%s: gap is longer than %d minutes; run the backfill script", symbol, REST_LIMIT
        )
    return len(closed)


async def fill_all_gaps(http: httpx.AsyncClient, client: Client) -> None:
    for symbol in SYMBOLS:
        try:
            filled = await fill_recent_gap(http, client, symbol)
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


async def stream_forever(client: Client) -> None:
    """Keep a connection open forever, reconnecting with exponential backoff."""
    buffer = RowBuffer()
    backoff_seconds = 1
    try:
        async with httpx.AsyncClient(timeout=10) as http:
            while True:
                try:
                    async with connect(STREAM_URL, ping_interval=20) as socket:
                        logger.info("Connected to %s", STREAM_URL)
                        backoff_seconds = 1
                        # Subscribed first, then fill: no minute can fall between the two.
                        # Overlap is fine; ReplacingMergeTree removes duplicates.
                        await fill_all_gaps(http, client)
                        await read_bars(socket, client, buffer)
                except (WebSocketException, OSError) as error:
                    # WebSocketException covers closes (Binance drops every connection
                    # after 24h) and bad handshakes; OSError covers network/DNS failures.
                    logger.warning("Stream lost (%s); reconnecting in %ds", error, backoff_seconds)
                await flush(client, buffer)
                await asyncio.sleep(backoff_seconds)
                backoff_seconds = min(backoff_seconds * 2, MAX_BACKOFF_SECONDS)
    finally:
        # Runs on Ctrl+C too. Plain (blocking) insert: the event loop is shutting down.
        rows = buffer.take_all()
        if rows:
            try:
                client.insert(TABLE, rows, column_names=COLUMNS)
                logger.info("Wrote %d buffered bars before exit", len(rows))
            except ClickHouseError:
                logger.exception("Lost %d buffered bars on exit", len(rows))


def main() -> None:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )
    logging.getLogger("httpx").setLevel(logging.WARNING)  # it logs every request at INFO
    client = get_client()
    try:
        asyncio.run(stream_forever(client))
    except KeyboardInterrupt:
        logger.info("Stopped by user")
    finally:
        client.close()


if __name__ == "__main__":
    main()
