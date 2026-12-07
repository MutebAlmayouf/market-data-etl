"""Every spot symbol Binance has ever published bulk files for, delisted ones included.

Binance's REST exchangeInfo only lists symbols that exist now. The bulk-file archive keeps
one folder per symbol forever, so its folder list is the full history of what was traded.
The archive is an S3 bucket; listing a "folder" returns XML, 1000 names per page.
"""

import re
import xml.etree.ElementTree as ET

import httpx

LISTING_URL = "https://s3-ap-northeast-1.amazonaws.com/data.binance.vision"
KLINES_PREFIX = "data/spot/monthly/klines/"
S3_NAMESPACE = {"s3": "http://s3.amazonaws.com/doc/2006-03-01/"}
# Plain names only: the archive also holds a few symbols with Chinese characters.
USDT_SYMBOL = re.compile(r"^[A-Z0-9]+USDT$")


def _listing_page(http: httpx.Client, marker: str) -> tuple[list[str], str | None]:
    """One page of folder names after `marker`, and the marker for the next page (or None)."""
    params = {"prefix": KLINES_PREFIX, "delimiter": "/", "marker": marker}
    response = http.get(LISTING_URL, params=params)
    response.raise_for_status()
    root = ET.fromstring(response.content)  # Binance's own bucket: plain XML, no DTDs
    folders = [
        element.text
        for element in root.findall("s3:CommonPrefixes/s3:Prefix", S3_NAMESPACE)
        if element.text
    ]
    truncated = root.findtext("s3:IsTruncated", default="false", namespaces=S3_NAMESPACE)
    next_marker = root.findtext("s3:NextMarker", namespaces=S3_NAMESPACE)
    return folders, next_marker if truncated == "true" and next_marker else None


def archived_usdt_symbols(http: httpx.Client) -> list[str]:
    """All XXXUSDT spot symbols in the archive, sorted, dead or alive."""
    symbols: list[str] = []
    marker: str | None = ""
    while marker is not None:
        folders, marker = _listing_page(http, marker)
        for folder in folders:
            symbol = folder.removeprefix(KLINES_PREFIX).rstrip("/")
            if USDT_SYMBOL.match(symbol):
                symbols.append(symbol)
    return sorted(symbols)
