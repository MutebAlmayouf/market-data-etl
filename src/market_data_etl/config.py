"""Settings, read from MARKET_DATA_ETL_* environment variables or the .env file.

Real environment variables win over .env, so CI and servers can set them directly.
"""

from pydantic import SecretStr
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(
        env_prefix="MARKET_DATA_ETL_",
        env_file=".env",
        extra="ignore",  # .env may hold variables for other tools
    )

    clickhouse_host: str = "localhost"
    clickhouse_port: int = 8123
    clickhouse_user: str
    clickhouse_password: SecretStr  # shows as ********** in logs and tracebacks
    clickhouse_database: str = "market_data"
