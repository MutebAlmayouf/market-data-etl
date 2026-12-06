"""Stream every Binance spot trade for a few symbols into market_data.crypto_trades.

Run:  uv run --env-file .env python -m market_data_etl.crypto_market_data
Stop: Ctrl+C (rows still in memory are written before exit).
"""

import asyncio
import json
import logging
import time
from datetime import UTC, datetime
from typing import Any

from clickhouse_connect.driver.client import Client
from clickhouse_connect.driver.exceptions import ClickHouseError
from websockets.asyncio.client import ClientConnection, connect
from websockets.exceptions import WebSocketException

from market_data_etl.utils.clickhouse import get_client

logger = logging.getLogger(__name__)

SYMBOLS = ("btcusdt", "ethusdt", "nearusdt", "fetusdt", "solusdt", "xrpusdt")
STREAM_URL = "wss://data-stream.binance.vision/stream?streams=" + "/".join(
    f"{symbol}@trade" for symbol in SYMBOLS
)

TABLE = "crypto_trades"
# Same order as the tuple to_row() returns. ingested_at is filled by ClickHouse.
COLUMNS = ("symbol", "trade_id", "trade_time", "price", "quantity", "is_buyer_maker")

BATCH_SIZE = 1000  # flush when this many rows are waiting...
FLUSH_INTERVAL_SECONDS = 1.0  # ...or when the oldest waiting row is this old
MAX_BACKOFF_SECONDS = 60
STATS_INTERVAL_SECONDS = 60

type TradeRow = tuple[str, int, datetime, float, float, bool]


def to_row(message: dict[str, Any]) -> TradeRow | None:
    """Turn one combined-stream message into a table row; None if it is not a trade."""
    trade = message.get("data", {})
    if trade.get("e") != "trade":
        return None
    return (
        trade["s"],  # symbol, e.g. "BTCUSDT"
        trade["t"],  # trade id, increases by 1 per trade per symbol
        datetime.fromtimestamp(trade["T"] / 1000, tz=UTC),  # trade time (ms since epoch)
        float(trade["p"]),  # price (Binance sends strings)
        float(trade["q"]),  # quantity
        trade["m"],  # True if the buyer was the maker, i.e. the trade was a sell
    )


class TradeBuffer:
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
        self.rows: list[TradeRow] = []
        self._oldest_row_at: float | None = None

    def add(self, row: TradeRow, now: float) -> None:
        if not self.rows:
            self._oldest_row_at = now
        self.rows.append(row)

    def is_flush_due(self, now: float) -> bool:
        if not self.rows or self._oldest_row_at is None:
            return False
        is_full = len(self.rows) >= self.batch_size
        is_old = now - self._oldest_row_at >= self.flush_interval_seconds
        return is_full or is_old

    def take_all(self) -> list[TradeRow]:
        """Empty the buffer and return what was in it."""
        rows, self.rows = self.rows, []
        self._oldest_row_at = None
        return rows

    def put_back(self, rows: list[TradeRow], now: float) -> None:
        """Return rows that failed to insert, ahead of any newer rows."""
        if rows:
            self.rows[:0] = rows
            self._oldest_row_at = now


async def flush(client: Client, buffer: TradeBuffer) -> int:
    """Insert everything in the buffer. Returns rows written (0 on failure)."""
    rows = buffer.take_all()
    if not rows:
        return 0
    try:
        # client.insert blocks; run it in a thread so websocket pings keep flowing.
        await asyncio.to_thread(client.insert, TABLE, rows, column_names=COLUMNS)
    except ClickHouseError:
        logger.exception("Insert of %d rows failed; will retry on next flush", len(rows))
        buffer.put_back(rows, time.monotonic())
        return 0
    return len(rows)


async def read_trades(socket: ClientConnection, client: Client, buffer: TradeBuffer) -> None:
    """Read trades until the connection drops (which raises)."""
    inserted_since_report = 0
    last_report = time.monotonic()
    while True:
        try:
            # Wake up at least every flush interval, even if no trade arrives,
            # so a quiet market cannot keep rows stuck in memory.
            raw = await asyncio.wait_for(socket.recv(), timeout=FLUSH_INTERVAL_SECONDS)
        except TimeoutError:
            raw = None

        now = time.monotonic()
        if raw is not None:
            row = to_row(json.loads(raw))
            if row is not None:
                buffer.add(row, now)

        if buffer.is_flush_due(now):
            inserted_since_report += await flush(client, buffer)

        if now - last_report >= STATS_INTERVAL_SECONDS:
            logger.info(
                "Inserted %d trades in the last %ds", inserted_since_report, STATS_INTERVAL_SECONDS
            )
            inserted_since_report = 0
            last_report = now


async def stream_forever(client: Client) -> None:
    """Keep a connection open forever, reconnecting with exponential backoff."""
    buffer = TradeBuffer()
    backoff_seconds = 1
    try:
        while True:
            try:
                async with connect(STREAM_URL, ping_interval=20) as socket:
                    logger.info("Connected to %s", STREAM_URL)
                    backoff_seconds = 1
                    await read_trades(socket, client, buffer)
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
                logger.info("Wrote %d buffered trades before exit", len(rows))
            except ClickHouseError:
                logger.exception("Lost %d buffered trades on exit", len(rows))


def main() -> None:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )
    client = get_client()
    try:
        asyncio.run(stream_forever(client))
    except KeyboardInterrupt:
        logger.info("Stopped by user")
    finally:
        client.close()


if __name__ == "__main__":
    main()
