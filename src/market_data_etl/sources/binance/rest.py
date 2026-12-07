"""Binance spot REST klines, paged, from the market-data-only host (no API key needed)."""

import asyncio
import time
from collections.abc import AsyncIterator
from datetime import UTC, date, datetime
from typing import Any

import httpx

from market_data_etl.sources.binance.parsing import BarRow, rest_kline_to_row

KLINES_URL = "https://data-api.binance.vision/api/v3/klines"
PAGE_LIMIT = 1000  # Binance maximum bars per request
ONE_MINUTE_MS = 60_000
ONE_DAY_MS = 86_400_000
# Each 1000-bar request costs 2 of the 6000 weight per minute; 0.2 s between pages uses
# at most ~600 a minute, leaving plenty for the stream and anything else on this IP.
PAGE_PAUSE_SECONDS = 0.2


async def closed_bar_pages(
    http: httpx.AsyncClient,
    symbol: str,
    start_ms: int | None,
    page_pause_seconds: float = PAGE_PAUSE_SECONDS,
) -> AsyncIterator[list[BarRow]]:
    """Yield pages of *closed* 1m bars from start_ms up to now, oldest first.

    With start_ms=None, yield only the newest page (a warm-up for an empty table).
    The bar still open right now is never included.
    """
    params: dict[str, str | int] = {"symbol": symbol, "interval": "1m", "limit": PAGE_LIMIT}
    if start_ms is not None:
        params["startTime"] = start_ms
    while True:
        response = await http.get(KLINES_URL, params=params)
        response.raise_for_status()
        klines: list[list[Any]] = response.json()

        now_ms = int(time.time() * 1000)
        closed = [kline for kline in klines if kline[6] < now_ms]  # index 6 = close_time
        if closed:
            yield [rest_kline_to_row(symbol, kline) for kline in closed]

        if start_ms is None or len(klines) < PAGE_LIMIT:
            return  # caught up (or warm-up done)
        params["startTime"] = int(klines[-1][0]) + ONE_MINUTE_MS
        await asyncio.sleep(page_pause_seconds)


def first_trading_day(http: httpx.Client, symbol: str) -> date | None:
    """The UTC day of the symbol's first bar on Binance, or None if Binance has no bars."""
    params: dict[str, str | int] = {"symbol": symbol, "interval": "1d", "startTime": 0, "limit": 1}
    response = http.get(KLINES_URL, params=params)
    response.raise_for_status()
    klines: list[list[Any]] = response.json()
    if not klines:
        return None
    return datetime.fromtimestamp(klines[0][0] / 1000, UTC).date()


def day_start_ms(day: date) -> int:
    return int(datetime.combine(day, datetime.min.time(), UTC).timestamp() * 1000)


def daily_bars(
    http: httpx.Client, symbol: str, first_day: date, last_day: date
) -> dict[date, tuple[float, float, float, float, float]]:
    """Binance's own 1d bars, (open, high, low, close, volume) by day, 1000 days a request."""
    params: dict[str, str | int] = {
        "symbol": symbol,
        "interval": "1d",
        "startTime": day_start_ms(first_day),
        "endTime": day_start_ms(last_day),
        "limit": PAGE_LIMIT,
    }
    bars: dict[date, tuple[float, float, float, float, float]] = {}
    while True:
        response = http.get(KLINES_URL, params=params)
        response.raise_for_status()
        klines: list[list[Any]] = response.json()
        for kline in klines:
            day = datetime.fromtimestamp(kline[0] / 1000, UTC).date()
            open_, high, low, close, volume = (float(value) for value in kline[1:6])
            bars[day] = (open_, high, low, close, volume)
        if len(klines) < PAGE_LIMIT:
            return bars
        params["startTime"] = int(klines[-1][0]) + ONE_DAY_MS
        time.sleep(PAGE_PAUSE_SECONDS)


def closed_daily_bars(
    http: httpx.Client,
    symbol: str,
    start_ms: int,
    page_pause_seconds: float = PAGE_PAUSE_SECONDS,
) -> list[BarRow]:
    """Binance's own *closed* 1d bars from start_ms up to yesterday, 1000 days a request.

    Same row shape as the 1m table, so the same parser and columns are used.
    """
    params: dict[str, str | int] = {
        "symbol": symbol,
        "interval": "1d",
        "startTime": start_ms,
        "limit": PAGE_LIMIT,
    }
    rows: list[BarRow] = []
    while True:
        response = http.get(KLINES_URL, params=params)
        response.raise_for_status()
        klines: list[list[Any]] = response.json()
        now_ms = int(time.time() * 1000)
        rows.extend(rest_kline_to_row(symbol, kline) for kline in klines if kline[6] < now_ms)
        if len(klines) < PAGE_LIMIT:
            return rows
        params["startTime"] = int(klines[-1][0]) + ONE_DAY_MS
        time.sleep(page_pause_seconds)


def one_day_of_bars(http: httpx.Client, symbol: str, day: date) -> list[BarRow]:
    """All 1m bars of one finished UTC day (two requests). Used to repair a day."""
    params: dict[str, str | int] = {
        "symbol": symbol,
        "interval": "1m",
        "startTime": day_start_ms(day),
        "endTime": day_start_ms(day) + ONE_DAY_MS - 1,
        "limit": PAGE_LIMIT,
    }
    rows: list[BarRow] = []
    while True:
        response = http.get(KLINES_URL, params=params)
        response.raise_for_status()
        klines: list[list[Any]] = response.json()
        rows.extend(rest_kline_to_row(symbol, kline) for kline in klines)
        if len(klines) < PAGE_LIMIT:
            return rows
        params["startTime"] = int(klines[-1][0]) + ONE_MINUTE_MS
        time.sleep(PAGE_PAUSE_SECONDS)
