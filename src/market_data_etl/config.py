"""Settings, read from MARKET_DATA_ETL_* environment variables or the .env file.

Real environment variables win over .env, so CI and servers can set them directly.
"""

from pathlib import Path
from typing import Annotated

from pydantic import SecretStr, field_validator
from pydantic_settings import BaseSettings, NoDecode, SettingsConfigDict

DEFAULT_CRYPTO_SYMBOLS = ["BTCUSDT", "ETHUSDT", "SOLUSDT", "XRPUSDT", "NEARUSDT", "FETUSDT"]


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

    # Optional here because only the US stock jobs need it; they fail clearly when it's missing.
    massive_api_key: SecretStr | None = None
    massive_base_url: str = "https://api.massive.com"
    massive_calls_per_minute: int = 5  # free (Basic) plan limit

    # Comma-separated in the environment: MARKET_DATA_ETL_CRYPTO_SYMBOLS=BTCUSDT,ETHUSDT
    crypto_symbols: Annotated[list[str], NoDecode] = DEFAULT_CRYPTO_SYMBOLS
    # Downloaded bulk files are cached here (gitignored) so reruns don't download again.
    raw_dir: Path = Path("data/raw")

    @field_validator("crypto_symbols", mode="before")
    @classmethod
    def _split_symbols(cls, value: object) -> object:
        if isinstance(value, str):
            return [symbol.strip().upper() for symbol in value.split(",") if symbol.strip()]
        return value
