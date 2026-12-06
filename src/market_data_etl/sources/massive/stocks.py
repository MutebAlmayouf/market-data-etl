"""US stocks from Massive (ex-Polygon): one day's bars for every symbol, and splits.

Docs: https://massive.com/docs/rest/stocks/aggregates/daily-market-summary
      https://massive.com/docs/rest/stocks/corporate-actions/splits
"""

from datetime import date
from typing import Any

from market_data_etl.config import Settings
from market_data_etl.models import DailyBar, Market, Split
from market_data_etl.sources.base import SourceError
from market_data_etl.sources.http import HttpClient, RateLimiter

SOURCE = "massive"
GROUPED_DAILY_PATH = "/v2/aggs/grouped/locale/us/market/stocks/{session}"
SPLITS_PATH = "/stocks/v1/splits"
SPLITS_PAGE_SIZE = 5000  # the endpoint's maximum: fewer pages, fewer rate-limited calls
OK_STATUSES = frozenset({"OK", "DELAYED"})


class MassiveStocks:
    def __init__(self, http: HttpClient) -> None:
        self._http = http

    @classmethod
    def from_settings(cls, settings: Settings) -> MassiveStocks:
        if settings.massive_api_key is None:
            raise SourceError("MARKET_DATA_ETL_MASSIVE_API_KEY is not set")
        limiter = RateLimiter(calls=settings.massive_calls_per_minute, period_seconds=60)
        return cls(HttpClient(settings.massive_base_url, settings.massive_api_key, limiter))

    def close(self) -> None:
        self._http.close()

    def grouped_daily(self, session: date) -> list[DailyBar]:
        """Every US stock's bar for one session, unadjusted. One API call.

        An empty list means the source has no bars for that date (e.g. a holiday);
        the quality checks decide whether that is a problem.
        """
        payload = self._http.get_json(
            GROUPED_DAILY_PATH.format(session=session.isoformat()),
            params={"adjusted": "false", "include_otc": "false"},
        )
        _check_status(payload)
        if payload.get("adjusted") is not False:
            # Adjusted prices change whenever a split happens; we store raw prices only.
            raise SourceError(f"Asked for unadjusted bars for {session} but got adjusted ones")
        return [_to_bar(item, session) for item in payload.get("results") or []]

    def splits(self, start: date, end: date) -> list[Split]:
        """Splits executed from start to end (both included), oldest first, all pages."""
        params: dict[str, str | int] | None = {
            "execution_date.gte": start.isoformat(),
            "execution_date.lte": end.isoformat(),
            "limit": SPLITS_PAGE_SIZE,
            "sort": "execution_date.asc",
        }
        url: str | None = SPLITS_PATH
        splits: list[Split] = []
        while url is not None:
            payload = self._http.get_json(url, params=params)
            _check_status(payload)
            splits.extend(_to_split(item) for item in payload.get("results") or [])
            url = payload.get("next_url")
            if url is not None and not url.startswith(self._http.base_url + "/"):
                # The client sends our key with every request: never to another host.
                raise SourceError(f"next_url points to another host: {url.split('?')[0]}")
            params = None  # next_url already holds the filters and the page cursor
        return splits


def _check_status(payload: dict[str, Any]) -> None:
    status = payload.get("status")
    if status not in OK_STATUSES:
        raise SourceError(f"Unexpected response status {status!r}: {payload.get('error', '')}")


def _to_bar(item: dict[str, Any], session: date) -> DailyBar:
    # Field names are Massive's one-letter keys. `t` is not used: the session we asked
    # for is the trade date, and timestamps would need time-zone care for no gain.
    return DailyBar(
        market=Market.US,
        symbol=item["T"],
        trade_date=session,
        open=float(item["o"]),
        high=float(item["h"]),
        low=float(item["l"]),
        close=float(item["c"]),
        volume=float(item["v"]),
        vwap=float(item["vw"]) if item.get("vw") is not None else None,
        trade_count=int(item["n"]) if item.get("n") is not None else None,
        source=SOURCE,
    )


def _to_split(item: dict[str, Any]) -> Split:
    return Split(
        market=Market.US,
        symbol=item["ticker"],
        execution_date=date.fromisoformat(item["execution_date"]),
        split_from=float(item["split_from"]),
        split_to=float(item["split_to"]),
        source=SOURCE,
    )
