import asyncio
import time
from datetime import date
from typing import Any

import httpx

from market_data_etl.sources.binance.parsing import BarRow
from market_data_etl.sources.binance.rest import (
    ONE_DAY_MS,
    ONE_MINUTE_MS,
    PAGE_LIMIT,
    closed_bar_pages,
    closed_daily_bars,
    first_trading_day,
    one_day_of_bars,
)

START_MS = 1_767_225_600_000  # 2026-01-01 00:00 UTC, long closed


def kline(open_ms: int) -> list[Any]:
    return [open_ms, "1", "2", "0.5", "1.5", "10", open_ms + 59_999, "15", 7, "4", "6", "0"]


def collect(
    pages: list[list[list[Any]]], start_ms: int | None
) -> tuple[list[BarRow], list[httpx.Request]]:
    """Run closed_bar_pages against a fake server that answers with `pages` in order."""
    requests: list[httpx.Request] = []
    queue = list(pages)

    def respond(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        return httpx.Response(200, json=queue.pop(0))

    async def run() -> list[BarRow]:
        rows: list[BarRow] = []
        transport = httpx.MockTransport(respond)
        async with httpx.AsyncClient(transport=transport) as http:
            async for page in closed_bar_pages(http, "BTCUSDT", start_ms, page_pause_seconds=0):
                rows.extend(page)
        return rows

    return asyncio.run(run()), requests


def test_pages_until_caught_up() -> None:
    full_page = [kline(START_MS + i * ONE_MINUTE_MS) for i in range(PAGE_LIMIT)]
    last_page = [kline(START_MS + (PAGE_LIMIT + i) * ONE_MINUTE_MS) for i in range(3)]

    rows, requests = collect([full_page, last_page], START_MS)

    assert len(rows) == PAGE_LIMIT + 3
    assert len(requests) == 2
    # The second page starts right after the last bar of the first.
    assert requests[1].url.params["startTime"] == str(START_MS + PAGE_LIMIT * ONE_MINUTE_MS)


def test_bar_still_open_is_left_out() -> None:
    now_minute = int(time.time() * 1000) // ONE_MINUTE_MS * ONE_MINUTE_MS
    page = [kline(now_minute - ONE_MINUTE_MS), kline(now_minute)]  # last one is still open

    rows, _ = collect([page], now_minute - ONE_MINUTE_MS)

    assert len(rows) == 1


def test_without_start_only_the_newest_page_is_fetched() -> None:
    full_page = [kline(START_MS + i * ONE_MINUTE_MS) for i in range(PAGE_LIMIT)]

    rows, requests = collect([full_page], None)

    assert len(requests) == 1
    assert "startTime" not in requests[0].url.params
    assert len(rows) == PAGE_LIMIT


def first_day_server(body: list[list[Any]]) -> httpx.Client:
    def respond(request: httpx.Request) -> httpx.Response:
        assert request.url.params["interval"] == "1d"
        assert request.url.params["startTime"] == "0"
        return httpx.Response(200, json=body)

    return httpx.Client(transport=httpx.MockTransport(respond))


def test_first_trading_day_is_the_day_of_the_first_daily_bar() -> None:
    sol_listing_ms = 1_597_104_000_000  # 2020-08-11 00:00 UTC

    assert first_trading_day(first_day_server([kline(sol_listing_ms)]), "SOLUSDT") == date(
        2020, 8, 11
    )


def test_unknown_symbol_has_no_first_day() -> None:
    assert first_trading_day(first_day_server([]), "NOPEUSDT") is None


def test_one_day_of_bars_takes_two_pages_within_the_day() -> None:
    day_start = 1_767_225_600_000  # 2026-01-01
    requests: list[httpx.Request] = []

    def respond(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        start = int(request.url.params["startTime"])
        count = min(PAGE_LIMIT, (day_start + 1440 * ONE_MINUTE_MS - start) // ONE_MINUTE_MS)
        return httpx.Response(200, json=[kline(start + i * ONE_MINUTE_MS) for i in range(count)])

    http = httpx.Client(transport=httpx.MockTransport(respond))
    rows = one_day_of_bars(http, "BTCUSDT", date(2026, 1, 1))

    assert len(rows) == 1440
    assert [r.url.params["endTime"] for r in requests] == [str(day_start + 86_400_000 - 1)] * 2


def daily_kline(open_ms: int) -> list[Any]:
    return [open_ms, "1", "2", "0.5", "1.5", "10", open_ms + ONE_DAY_MS - 1, "15", 7, "4", "6", "0"]


def test_daily_bars_page_by_day_and_leave_out_today() -> None:
    today_ms = int(time.time() * 1000) // ONE_DAY_MS * ONE_DAY_MS
    first_ms = today_ms - PAGE_LIMIT * ONE_DAY_MS  # 1000 closed days, then today
    requests: list[httpx.Request] = []

    def respond(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        start = int(request.url.params["startTime"])
        days = min(PAGE_LIMIT, (today_ms - start) // ONE_DAY_MS + 1)
        return httpx.Response(200, json=[daily_kline(start + i * ONE_DAY_MS) for i in range(days)])

    http = httpx.Client(transport=httpx.MockTransport(respond))
    rows = closed_daily_bars(http, "LUNAUSDT", first_ms, page_pause_seconds=0)

    assert len(rows) == PAGE_LIMIT  # today's bar is still open
    assert requests[1].url.params["startTime"] == str(first_ms + PAGE_LIMIT * ONE_DAY_MS)
    assert requests[0].url.params["interval"] == "1d"
