from urllib.parse import parse_qs, urlparse

import httpx

from market_data_etl.sources.binance.listing import KLINES_PREFIX, archived_usdt_symbols


def page(folders: list[str], next_marker: str | None) -> bytes:
    prefixes = "".join(
        f"<CommonPrefixes><Prefix>{KLINES_PREFIX}{name}/</Prefix></CommonPrefixes>"
        for name in folders
    )
    more = f"<NextMarker>{next_marker}</NextMarker><IsTruncated>true</IsTruncated>"
    last = "<IsTruncated>false</IsTruncated>"
    return (
        '<?xml version="1.0" encoding="UTF-8"?>'
        '<ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">'
        f"{more if next_marker else last}{prefixes}</ListBucketResult>"
    ).encode()


def test_all_pages_are_read_and_only_usdt_symbols_kept() -> None:
    markers: list[str] = []
    pages = [
        page(["BTCBUSD", "LUNAUSDT", "BTCUSDT"], f"{KLINES_PREFIX}BTCUSDT/"),
        page(["FTTUSDT", "币安人生USDT", "USDTTRY"], None),
    ]

    def respond(request: httpx.Request) -> httpx.Response:
        markers.append(parse_qs(urlparse(str(request.url)).query).get("marker", [""])[0])
        return httpx.Response(200, content=pages[len(markers) - 1])

    symbols = archived_usdt_symbols(httpx.Client(transport=httpx.MockTransport(respond)))

    assert symbols == ["BTCUSDT", "FTTUSDT", "LUNAUSDT"]
    assert markers == ["", f"{KLINES_PREFIX}BTCUSDT/"]
