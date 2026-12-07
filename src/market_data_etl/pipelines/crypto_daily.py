"""Load Binance's own daily bars for every USDT pair ever listed (crypto_bars_1d).

Why: research must be able to ask "which coins were the biggest in June 2021?" without
knowing what happened later. That needs volume for dead coins too (LUNA, FTT, ...), not
only for the coins we stream. Daily bars are tiny: one REST request covers 1000 days.

Resume: each symbol continues after its newest stored day, so a rerun only adds new days.
"""

import logging

import httpx

from market_data_etl.config import Settings
from market_data_etl.sources.binance.listing import archived_usdt_symbols
from market_data_etl.sources.binance.rest import ONE_DAY_MS, closed_daily_bars
from market_data_etl.store.clickhouse import get_client
from market_data_etl.store.crypto_bars import DAILY_TABLE, insert_bars, latest_open_time_ms

logger = logging.getLogger(__name__)


def run(settings: Settings, symbols: list[str] | None = None) -> dict[str, int]:
    """Load new daily bars per symbol (default: every USDT symbol in the archive).

    Returns rows loaded per symbol.
    """
    client = get_client(settings)
    loaded: dict[str, int] = {}
    try:
        with httpx.Client(timeout=60) as http:
            if symbols is None:
                symbols = archived_usdt_symbols(http)
                logger.info("Archive lists %d USDT symbols", len(symbols))
            for number, symbol in enumerate(symbols, start=1):
                newest = latest_open_time_ms(client, symbol, DAILY_TABLE)
                start_ms = 0 if newest is None else newest + ONE_DAY_MS
                rows = closed_daily_bars(http, symbol, start_ms)
                if rows:
                    insert_bars(client, rows, DAILY_TABLE)
                loaded[symbol] = len(rows)
                logger.info("[%d/%d] %s: %d days", number, len(symbols), symbol, len(rows))
    finally:
        client.close()
    return loaded
