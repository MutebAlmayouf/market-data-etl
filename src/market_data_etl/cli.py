"""The `market-data-etl` command. Each subcommand is one job a scheduler or a person can run."""

import logging
from typing import Annotated

import typer

app = typer.Typer(help="Market data ETL: pull market data, check it, load it into ClickHouse.")


@app.callback()
def setup(
    verbose: Annotated[bool, typer.Option("--verbose", "-v", help="Log at DEBUG level.")] = False,
) -> None:
    """Runs before every subcommand: one logging setup for the whole tool."""
    logging.basicConfig(
        level=logging.DEBUG if verbose else logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )
    # httpx logs every request URL at INFO; URLs can carry API keys.
    logging.getLogger("httpx").setLevel(logging.WARNING)
    logging.getLogger("httpcore").setLevel(logging.WARNING)


@app.command()
def stream_crypto() -> None:
    """Stream closed 1-minute Binance bars into ClickHouse until Ctrl+C."""
    # Imported inside the command so `--help` doesn't load websockets and clickhouse-connect.
    from market_data_etl.crypto_market_data import run

    run()
