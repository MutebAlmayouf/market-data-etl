"""Reads and writes for the crypto bar tables (1m, and Binance's 1d) and the backfill file log."""

from clickhouse_connect.driver.client import Client

from market_data_etl.sources.binance.parsing import BarRow

TABLE = "crypto_bars_1m"
DAILY_TABLE = "crypto_bars_1d"  # same columns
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
FILES_TABLE = "crypto_backfill_files"


def insert_bars(client: Client, rows: list[BarRow], table: str = TABLE) -> None:
    client.insert(table, rows, column_names=COLUMNS)


def latest_open_time_ms(client: Client, symbol: str, table: str = TABLE) -> int | None:
    """Open time (ms) of the newest stored bar for a symbol, or None if there is none."""
    result = client.query(
        f"SELECT toUnixTimestamp(maxOrNull(open_time)) FROM {table} "
        "WHERE symbol = {symbol:String}",
        parameters={"symbol": symbol},
    )
    seconds = result.result_rows[0][0]
    return None if seconds is None else int(seconds) * 1000


def loaded_files(client: Client, symbol: str) -> set[str]:
    """Names of bulk files already loaded for a symbol (so a rerun skips them)."""
    result = client.query(
        f"SELECT file_name FROM {FILES_TABLE} FINAL WHERE symbol = {{symbol:String}}",
        parameters={"symbol": symbol},
    )
    return {row[0] for row in result.result_rows}


def record_loaded_file(
    client: Client, symbol: str, file_name: str, checksum: str, rows: int
) -> None:
    client.insert(
        FILES_TABLE,
        [[symbol, file_name, checksum, rows]],
        column_names=["symbol", "file_name", "checksum", "rows"],
    )
