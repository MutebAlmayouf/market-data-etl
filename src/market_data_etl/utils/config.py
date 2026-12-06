"""Settings read from environment variables.

Values come from the process environment. Locally, load them from .env with
`uv run --env-file .env ...`; in CI or a server, set them in the environment directly.
"""

import os
from dataclasses import dataclass


@dataclass(frozen=True)
class ClickHouseSettings:
    host: str
    port: int
    username: str
    password: str
    database: str = "market_data"


def load_clickhouse_settings() -> ClickHouseSettings:
    """Build ClickHouse settings from the environment.

    The user and password names have no MARKET_DATA_ETL_ prefix because the same
    variables also create the user inside the ClickHouse container (docker-compose).
    """
    return ClickHouseSettings(
        host=os.environ.get("MARKET_DATA_ETL_CLICKHOUSE_HOST", "localhost"),
        port=int(os.environ.get("MARKET_DATA_ETL_CLICKHOUSE_PORT", "8123")),
        username=_require("CLICKHOUSE_USER"),
        password=_require("CLICKHOUSE_PASSWORD"),
    )


def _require(name: str) -> str:
    value = os.environ.get(name)
    if not value:
        raise RuntimeError(
            f"Environment variable {name} is not set. "
            "Run with `uv run --env-file .env ...` or export it."
        )
    return value
