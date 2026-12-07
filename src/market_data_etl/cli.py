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
def init_db() -> None:
    """Create or update the ClickHouse tables. Safe to run any number of times."""
    from market_data_etl.store.clickhouse import get_client
    from market_data_etl.store.migrate import MigrationError, apply_migrations

    client = get_client()
    try:
        applied = apply_migrations(client)
    except MigrationError as error:
        typer.echo(f"init-db failed: {error}", err=True)
        raise typer.Exit(code=1) from error
    finally:
        client.close()
    typer.echo(
        f"Applied {len(applied)} migration(s)" + (f": {', '.join(applied)}" if applied else "")
    )


@app.command()
def stream_crypto() -> None:
    """Stream closed 1-minute Binance bars into ClickHouse until Ctrl+C."""
    # Imported inside the command so `--help` doesn't load websockets and clickhouse-connect.
    from market_data_etl.config import Settings
    from market_data_etl.pipelines.crypto_stream import run

    run(Settings())  # type: ignore[call-arg]  # required fields come from env or .env


@app.command()
def backfill_crypto(
    start: Annotated[
        str, typer.Option(help="First day to load (YYYY-MM-DD); Binance data begins 2017-08.")
    ] = "2017-08-01",
    symbol: Annotated[
        list[str] | None,
        typer.Option(help="Symbol to load; repeat for several. Default: all configured."),
    ] = None,
) -> None:
    """Load 1-minute history from Binance's bulk files, then the last days from REST.

    Safe to rerun: files already loaded are skipped.
    """
    from datetime import date

    from market_data_etl.config import Settings
    from market_data_etl.pipelines.crypto_backfill import run

    settings = Settings()  # type: ignore[call-arg]
    symbols = [s.upper() for s in symbol] if symbol else settings.crypto_symbols
    loaded = run(settings, symbols, date.fromisoformat(start))
    for name, rows in loaded.items():
        typer.echo(f"{name}: {rows:,} bars loaded")


@app.command()
def load_crypto_daily(
    symbol: Annotated[
        list[str] | None,
        typer.Option(help="Symbol to load; repeat for several. Default: every USDT pair ever."),
    ] = None,
) -> None:
    """Load Binance's own daily bars for every USDT pair, delisted ones included.

    Used to rank coins by volume at a past date. Safe to rerun: only new days are added.
    """
    from market_data_etl.config import Settings
    from market_data_etl.pipelines.crypto_daily import run

    settings = Settings()  # type: ignore[call-arg]
    loaded = run(settings, [s.upper() for s in symbol] if symbol else None)
    with_rows = sum(1 for rows in loaded.values() if rows)
    typer.echo(
        f"{len(loaded)} symbols checked, {with_rows} with new days, "
        f"{sum(loaded.values()):,} days loaded"
    )


@app.command()
def check_crypto(
    repair: Annotated[
        bool, typer.Option(help="Fetch days that differ from Binance again from REST.")
    ] = False,
    symbol: Annotated[
        list[str] | None,
        typer.Option(help="Symbol to check; repeat for several. Default: all configured."),
    ] = None,
) -> None:
    """Report duplicates, missing minutes and a cross-check against Binance. Exit 1 on problems."""
    from market_data_etl.config import Settings
    from market_data_etl.pipelines.crypto_check import format_report, run
    from market_data_etl.store.clickhouse import get_client

    settings = Settings()  # type: ignore[call-arg]
    client = get_client(settings)
    try:
        symbols = [s.upper() for s in symbol] if symbol else settings.crypto_symbols
        reports = run(client, symbols, repair)
    finally:
        client.close()
    for report in reports:
        typer.echo(format_report(report))
    if not all(report.ok for report in reports):
        raise typer.Exit(code=1)
