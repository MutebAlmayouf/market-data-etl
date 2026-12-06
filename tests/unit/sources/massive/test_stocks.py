import json
from datetime import date
from pathlib import Path
from typing import Any

import httpx
import pytest
from pydantic import SecretStr

from market_data_etl.config import Settings
from market_data_etl.models import DailyBar, Market, Split
from market_data_etl.sources.base import SourceError
from market_data_etl.sources.http import HttpClient, RateLimiter
from market_data_etl.sources.massive.stocks import MassiveStocks

FIXTURES = Path(__file__).parents[3] / "fixtures" / "massive"
BASE_URL = "https://api.massive.com"


def fixture(name: str) -> dict[str, Any]:
    data: dict[str, Any] = json.loads((FIXTURES / name).read_text(encoding="utf-8"))
    return data


def make_source(*bodies: dict[str, Any]) -> tuple[MassiveStocks, list[httpx.Request]]:
    """A MassiveStocks whose server answers with `bodies` (HTTP 200) in order."""
    requests: list[httpx.Request] = []
    queue = list(bodies)

    def respond(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        return httpx.Response(200, json=queue.pop(0))

    limiter = RateLimiter(calls=1000, sleep=lambda _: None)
    http = HttpClient(
        BASE_URL, SecretStr("test-key"), limiter, transport=httpx.MockTransport(respond)
    )
    return MassiveStocks(http), requests


# --- grouped_daily ------------------------------------------------------------


def test_grouped_daily_requests_unadjusted_bars_for_the_session() -> None:
    source, requests = make_source(fixture("grouped_daily_2026-12-04.json"))

    source.grouped_daily(date(2026, 12, 4))

    url = requests[0].url
    assert url.path == "/v2/aggs/grouped/locale/us/market/stocks/2026-12-04"
    assert url.params["adjusted"] == "false"
    assert url.params["include_otc"] == "false"


def test_grouped_daily_maps_fields() -> None:
    source, _ = make_source(fixture("grouped_daily_2026-12-04.json"))

    bars = source.grouped_daily(date(2026, 12, 4))

    assert len(bars) == 3
    assert bars[0] == DailyBar(
        market=Market.US,
        symbol="AAPL",
        trade_date=date(2026, 12, 4),
        open=240.02,
        high=243.51,
        low=239.12,
        close=242.84,
        volume=51034120.0,
        vwap=241.73,
        trade_count=610245,
        source="massive",
    )


def test_grouped_daily_allows_missing_vwap_and_trade_count() -> None:
    source, _ = make_source(fixture("grouped_daily_2026-12-04.json"))

    newco = source.grouped_daily(date(2026, 12, 4))[2]

    assert newco.symbol == "NEWCO"
    assert newco.vwap is None
    assert newco.trade_count is None


def test_grouped_daily_with_no_results_is_empty() -> None:
    source, _ = make_source({"adjusted": False, "queryCount": 0, "resultsCount": 0, "status": "OK"})

    assert source.grouped_daily(date(2026, 12, 25)) == []


def test_grouped_daily_rejects_adjusted_response() -> None:
    body = fixture("grouped_daily_2026-12-04.json") | {"adjusted": True}
    source, _ = make_source(body)

    with pytest.raises(SourceError, match="got adjusted"):
        source.grouped_daily(date(2026, 12, 4))


def test_error_status_in_body_is_an_error() -> None:
    source, _ = make_source({"status": "ERROR", "error": "Something broke"})

    with pytest.raises(SourceError, match="Something broke"):
        source.grouped_daily(date(2026, 12, 4))


# --- splits ---------------------------------------------------------------------


def test_splits_follows_next_url_exactly() -> None:
    page_1 = fixture("splits_page_1.json")
    source, requests = make_source(page_1, fixture("splits_page_2.json"))

    splits = source.splits(date(2025, 1, 1), date(2026, 12, 4))

    assert splits == [
        Split(Market.US, "AAA", date(2025, 6, 10), 1.0, 4.0, "massive"),
        Split(Market.US, "BBB", date(2026, 3, 2), 10.0, 1.0, "massive"),
    ]
    first, second = requests
    assert first.url.params["execution_date.gte"] == "2025-01-01"
    assert first.url.params["execution_date.lte"] == "2026-12-04"
    assert first.url.params["sort"] == "execution_date.asc"
    # The second request is next_url untouched: same cursor, no params added.
    assert str(second.url) == page_1["next_url"]


def test_splits_refuses_next_url_on_another_host() -> None:
    page = fixture("splits_page_1.json") | {"next_url": "https://evil.example/steal?cursor=x"}
    source, requests = make_source(page)

    with pytest.raises(SourceError, match="another host"):
        source.splits(date(2025, 1, 1), date(2026, 12, 4))
    assert len(requests) == 1  # the key was never sent there


# --- from_settings --------------------------------------------------------------


def test_missing_api_key_fails_clearly() -> None:
    settings = Settings(
        _env_file=None,  # type: ignore[call-arg]
        clickhouse_user="etl",
        clickhouse_password=SecretStr("x"),
        massive_api_key=None,
    )

    with pytest.raises(SourceError, match="MASSIVE_API_KEY is not set"):
        MassiveStocks.from_settings(settings)
