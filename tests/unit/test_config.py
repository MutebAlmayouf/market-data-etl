import pytest
from pydantic import ValidationError

from market_data_etl.config import Settings


def test_reads_prefixed_environment_variables(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("MARKET_DATA_ETL_CLICKHOUSE_USER", "etl")
    monkeypatch.setenv("MARKET_DATA_ETL_CLICKHOUSE_PASSWORD", "s3cret")
    monkeypatch.setenv("MARKET_DATA_ETL_CLICKHOUSE_PORT", "18123")
    monkeypatch.delenv("MARKET_DATA_ETL_CLICKHOUSE_HOST", raising=False)  # test the default

    settings = Settings(_env_file=None)  # type: ignore[call-arg]  # never read the real .env

    assert settings.clickhouse_user == "etl"
    assert settings.clickhouse_password.get_secret_value() == "s3cret"
    assert settings.clickhouse_port == 18123
    assert settings.clickhouse_host == "localhost"


def test_missing_user_fails_with_field_name(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("MARKET_DATA_ETL_CLICKHOUSE_USER", raising=False)
    monkeypatch.setenv("MARKET_DATA_ETL_CLICKHOUSE_PASSWORD", "s3cret")

    with pytest.raises(ValidationError, match="clickhouse_user"):
        Settings(_env_file=None)  # type: ignore[call-arg]


def test_password_is_hidden_when_printed(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("MARKET_DATA_ETL_CLICKHOUSE_USER", "etl")
    monkeypatch.setenv("MARKET_DATA_ETL_CLICKHOUSE_PASSWORD", "s3cret")

    settings = Settings(_env_file=None)  # type: ignore[call-arg]

    assert "s3cret" not in repr(settings)
    assert "s3cret" not in str(settings)


def test_crypto_symbols_from_comma_separated_env(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("MARKET_DATA_ETL_CLICKHOUSE_USER", "etl")
    monkeypatch.setenv("MARKET_DATA_ETL_CLICKHOUSE_PASSWORD", "s3cret")
    monkeypatch.setenv("MARKET_DATA_ETL_CRYPTO_SYMBOLS", "btcusdt, ETHUSDT ,")

    settings = Settings(_env_file=None)  # type: ignore[call-arg]

    assert settings.crypto_symbols == ["BTCUSDT", "ETHUSDT"]
