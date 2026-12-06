from datetime import date

import pytest
from clickhouse_connect.driver.client import Client

from market_data_etl.store.migrate import apply_migrations, load_migrations

pytestmark = pytest.mark.integration


def test_init_db_runs_twice_without_error(clickhouse: Client) -> None:
    all_files = [m.filename for m in load_migrations()]

    assert apply_migrations(clickhouse) == all_files
    assert apply_migrations(clickhouse) == []  # second run: nothing to do


def test_same_bar_twice_is_one_row_with_final(clickhouse: Client) -> None:
    apply_migrations(clickhouse)
    columns = [
        "market",
        "symbol",
        "trade_date",
        "open",
        "high",
        "low",
        "close",
        "volume",
        "vwap",
        "trade_count",
        "source",
    ]
    bar = [
        "us",
        "AAPL",
        date(2026, 12, 4),
        240.0,
        243.5,
        239.1,
        242.8,
        51_000_000.0,
        241.7,
        610_000,
        "massive",
    ]

    clickhouse.insert("bars_daily", [bar], column_names=columns)
    clickhouse.insert("bars_daily", [bar], column_names=columns)  # a re-run of the same day

    rows = clickhouse.query("SELECT count() FROM bars_daily FINAL").result_rows
    assert rows[0][0] == 1
