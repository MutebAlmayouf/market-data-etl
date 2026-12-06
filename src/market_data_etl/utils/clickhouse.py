"""One place to create ClickHouse clients."""

import clickhouse_connect
from clickhouse_connect.driver.client import Client

from market_data_etl.utils.config import ClickHouseSettings, load_clickhouse_settings


def get_client(settings: ClickHouseSettings | None = None) -> Client:
    """Return a connected ClickHouse client (HTTP interface).

    Fails fast here, at startup, if the server is down or the login is wrong.
    """
    settings = settings or load_clickhouse_settings()
    return clickhouse_connect.get_client(
        host=settings.host,
        port=settings.port,
        username=settings.username,
        password=settings.password,
        database=settings.database,
    )
