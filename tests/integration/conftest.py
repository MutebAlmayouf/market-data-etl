"""Integration tests run against a real ClickHouse, in a throwaway database.

Run them with `uv run pytest -m integration` (ClickHouse must be up).
"""

from collections.abc import Iterator

import pytest
from clickhouse_connect.driver.client import Client

from market_data_etl.config import Settings
from market_data_etl.store.clickhouse import get_client

TEST_DATABASE = "market_data_test"


@pytest.fixture
def clickhouse() -> Iterator[Client]:
    """A client on an empty test database that is dropped afterwards."""
    settings = Settings()  # type: ignore[call-arg]  # credentials come from env or .env
    admin = get_client(settings.model_copy(update={"clickhouse_database": "default"}))
    admin.command(f"DROP DATABASE IF EXISTS {TEST_DATABASE}")
    admin.command(f"CREATE DATABASE {TEST_DATABASE}")
    client = get_client(settings.model_copy(update={"clickhouse_database": TEST_DATABASE}))
    try:
        yield client
    finally:
        client.close()
        admin.command(f"DROP DATABASE IF EXISTS {TEST_DATABASE}")
        admin.close()
