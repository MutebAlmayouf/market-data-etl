"""One place to create ClickHouse clients."""

import clickhouse_connect
from clickhouse_connect.driver.client import Client

from market_data_etl.config import Settings


def get_client(settings: Settings | None = None) -> Client:
    """Return a connected ClickHouse client (HTTP interface).

    Fails fast here, at startup, if the server is down or the login is wrong.
    """
    settings = settings or Settings()  # type: ignore[call-arg]  # required fields come from env
    return clickhouse_connect.get_client(
        host=settings.clickhouse_host,
        port=settings.clickhouse_port,
        username=settings.clickhouse_user,
        password=settings.clickhouse_password.get_secret_value(),
        database=settings.clickhouse_database,
    )
