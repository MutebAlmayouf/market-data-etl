"""Turn Binance kline data (stream messages, REST arrays, bulk-file CSV rows) into table rows.

All three formats describe the same 1-minute bar, so they share one row builder.
"""

from datetime import UTC, datetime
from typing import Any

# Same column order as table crypto_bars_1m (ingested_at is filled by ClickHouse).
type BarRow = tuple[str, datetime, float, float, float, float, float, float, int, float, float]

# Binance switched spot bulk files from milliseconds to microseconds on 2025-01-01.
# A millisecond timestamp today is ~1.8e12; a microsecond one is ~1.8e15.
MICROSECONDS_THRESHOLD = 10**14


def timestamp_to_datetime(value: int) -> datetime:
    """Binance timestamp (milliseconds, or microseconds in newer files) to a UTC datetime."""
    divisor = 1_000_000 if value >= MICROSECONDS_THRESHOLD else 1_000
    return datetime.fromtimestamp(value / divisor, tz=UTC)


def _bar_row(
    symbol: str,
    open_time: int,
    open_: str,
    high: str,
    low: str,
    close: str,
    volume: str,
    quote_volume: str,
    trade_count: int | str,
    taker_buy_volume: str,
    taker_buy_quote_volume: str,
) -> BarRow:
    """Build a row from Binance's raw values (numbers usually arrive as strings)."""
    return (
        symbol,
        timestamp_to_datetime(int(open_time)),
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
        open_time=kline["t"],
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
    """Turn one REST kline array (or bulk-file CSV row) into a row.

    Order: [open_time, open, high, low, close, volume, close_time,
            quote_volume, trade_count, taker_buy_volume, taker_buy_quote_volume, ignore]
    """
    return _bar_row(
        symbol=symbol,
        open_time=kline[0],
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


def csv_row_to_row(symbol: str, fields: list[str]) -> BarRow | None:
    """One line of a bulk kline CSV; None for a header line.

    The CSV has the same 12 columns as the REST array, all as text.
    """
    if not fields or not fields[0].strip().isdigit():
        return None  # some files start with a header line
    return rest_kline_to_row(symbol, fields)
