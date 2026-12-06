"""Check crypto_bars_1m: duplicates, day coverage, and a cross-check against Binance.

- Duplicates: more than one row per (symbol, minute) after FINAL. Must be zero.
- Off-minute rows: open_time not on a whole minute (a shifted bar from an old zip). Must be zero.
- Coverage: days with fewer than 1440 minutes, and whole days missing. Binance has real
  maintenance gaps, so these are reported for a person to judge, not treated as failures.
- Cross-check: every day's bar built from our 1-minute bars must match Binance's own 1d
  bar. The bulk zips have a few truncated minutes that REST has complete, so a day that
  differs can be repaired: its 1440 minutes are fetched again from REST. The new rows have
  a later ingested_at, so they replace the old ones.

Run: uv run market-data-etl check-crypto [--repair]   (exit code 1 if problems remain)
"""

import math
from dataclasses import dataclass, field
from datetime import UTC, date, datetime, timedelta

import httpx
from clickhouse_connect.driver.client import Client

from market_data_etl.sources.binance.rest import daily_bars, one_day_of_bars
from market_data_etl.store.crypto_bars import TABLE, insert_bars

MINUTES_PER_DAY = 1440
PRICE_TOLERANCE = 1e-9  # relative; prices are copied, not computed, so must match exactly
VOLUME_TOLERANCE = 1e-6  # relative; summing 1440 floats leaves tiny rounding differences

DailyBar = tuple[float, float, float, float, float]  # open, high, low, close, volume

# Binance fills a minute without trades with the previous close (volume 0), but its 1d bar
# opens at the day's first trade. So the day is built from minutes that had trades, unless
# it had none at all.
OUR_DAILY_BARS_SQL = f"""
SELECT
    toDate(open_time) AS day,
    if(countIf(volume > 0) > 0, argMinIf(open, open_time, volume > 0), argMin(open, open_time)),
    if(countIf(volume > 0) > 0, maxIf(high, volume > 0), max(high)),
    if(countIf(volume > 0) > 0, minIf(low, volume > 0), min(low)),
    if(countIf(volume > 0) > 0, argMaxIf(close, open_time, volume > 0), argMax(close, open_time)),
    sum(volume)
FROM {TABLE} FINAL
WHERE symbol = {{symbol:String}} AND toDate(open_time) BETWEEN {{first:Date}} AND {{last:Date}}
GROUP BY day
"""


@dataclass
class SymbolReport:
    symbol: str
    first_day: date
    last_day: date
    rows: int
    duplicates: int
    off_minute_rows: int
    short_days: list[tuple[date, int]] = field(default_factory=list)  # (day, minutes)
    missing_days: list[date] = field(default_factory=list)
    days_cross_checked: int = 0
    repaired_days: list[date] = field(default_factory=list)
    mismatches: list[str] = field(default_factory=list)  # still different after any repair

    @property
    def ok(self) -> bool:
        return self.duplicates == 0 and self.off_minute_rows == 0 and not self.mismatches


def minutes_per_day(client: Client, symbol: str) -> dict[date, int]:
    result = client.query(
        f"SELECT toDate(open_time) AS day, count() FROM {TABLE} FINAL "
        "WHERE symbol = {symbol:String} GROUP BY day ORDER BY day",
        parameters={"symbol": symbol},
    )
    return {day: int(count) for day, count in result.result_rows}


def duplicate_rows(client: Client, symbol: str) -> int:
    result = client.query(
        f"SELECT count() - uniqExact(open_time) FROM {TABLE} FINAL "
        "WHERE symbol = {symbol:String}",
        parameters={"symbol": symbol},
    )
    return int(result.result_rows[0][0])


def off_minute_rows(client: Client, symbol: str) -> int:
    result = client.query(
        f"SELECT count() FROM {TABLE} FINAL "
        "WHERE symbol = {symbol:String} AND toSecond(open_time) != 0",
        parameters={"symbol": symbol},
    )
    return int(result.result_rows[0][0])


def find_coverage_gaps(
    counts: dict[date, int], first_day: date, last_full_day: date
) -> tuple[list[tuple[date, int]], list[date]]:
    """(short days, missing days) between the first full day and last_full_day.

    The listing day is skipped: trading starts part-way through it.
    """
    short: list[tuple[date, int]] = []
    missing: list[date] = []
    day = first_day + timedelta(days=1)
    while day <= last_full_day:
        minutes = counts.get(day)
        if minutes is None:
            missing.append(day)
        elif minutes < MINUTES_PER_DAY:
            short.append((day, minutes))
        day += timedelta(days=1)
    return short, missing


def our_daily_bars(client: Client, symbol: str, first: date, last: date) -> dict[date, DailyBar]:
    result = client.query(
        OUR_DAILY_BARS_SQL, parameters={"symbol": symbol, "first": first, "last": last}
    )
    return {
        row[0]: (float(row[1]), float(row[2]), float(row[3]), float(row[4]), float(row[5]))
        for row in result.result_rows
    }


def compare_daily_bars(ours: DailyBar, theirs: DailyBar) -> list[str]:
    """Names of fields that differ: open, high, low, close (exact) and volume (rounded)."""
    names = ("open", "high", "low", "close", "volume")
    differences = []
    for name, mine, binance in zip(names, ours, theirs, strict=True):
        tolerance = VOLUME_TOLERANCE if name == "volume" else PRICE_TOLERANCE
        if not math.isclose(mine, binance, rel_tol=tolerance):
            differences.append(f"{name} {mine} vs {binance}")
    return differences


def mismatched_days(
    ours: dict[date, DailyBar], theirs: dict[date, DailyBar]
) -> dict[date, list[str]]:
    """Days we have whose bar differs from Binance's (or that Binance doesn't have)."""
    mismatches: dict[date, list[str]] = {}
    for day, our_bar in sorted(ours.items()):
        their_bar = theirs.get(day)
        if their_bar is None:
            mismatches[day] = ["Binance has no 1d bar"]
        elif differences := compare_daily_bars(our_bar, their_bar):
            mismatches[day] = differences
    return mismatches


def check_symbol(
    client: Client, http: httpx.Client, symbol: str, today: date, repair: bool
) -> SymbolReport | None:
    counts = minutes_per_day(client, symbol)
    if not counts:
        return None
    first_day, last_day = min(counts), max(counts)
    last_full_day = min(last_day, today - timedelta(days=1))
    short, missing = find_coverage_gaps(counts, first_day, last_full_day)
    report = SymbolReport(
        symbol=symbol,
        first_day=first_day,
        last_day=last_day,
        rows=sum(counts.values()),
        duplicates=duplicate_rows(client, symbol),
        off_minute_rows=off_minute_rows(client, symbol),
        short_days=short,
        missing_days=missing,
    )

    theirs = daily_bars(http, symbol, first_day, last_full_day)
    ours = our_daily_bars(client, symbol, first_day, last_full_day)
    report.days_cross_checked = len(ours)
    mismatches = mismatched_days(ours, theirs)

    if repair and mismatches:
        for day in mismatches:
            insert_bars(client, one_day_of_bars(http, symbol, day))
        report.repaired_days = list(mismatches)
        repaired = our_daily_bars(client, symbol, min(mismatches), max(mismatches))
        mismatches = mismatched_days(
            {day: repaired[day] for day in mismatches if day in repaired}, theirs
        )

    report.mismatches = [f"{day}: " + "; ".join(diffs) for day, diffs in mismatches.items()]
    return report


def format_report(report: SymbolReport, max_listed: int = 10) -> str:
    lines = [
        f"{report.symbol}: {report.rows:,} bars, {report.first_day} to {report.last_day}",
        f"  duplicates: {report.duplicates}, off-minute rows: {report.off_minute_rows}",
        f"  short days: {len(report.short_days)}, missing days: {len(report.missing_days)}",
    ]
    worst = sorted(report.short_days, key=lambda item: item[1])[:5]
    if worst:
        lines.append("  fewest minutes: " + ", ".join(f"{day} ({n})" for day, n in worst))
    if report.missing_days:
        lines.append("  missing: " + ", ".join(str(day) for day in report.missing_days[:5]))
    if report.repaired_days:
        lines.append(f"  repaired from REST: {len(report.repaired_days)} days")
    status = "OK" if not report.mismatches else f"{len(report.mismatches)} MISMATCHES"
    lines.append(f"  cross-check vs Binance 1d: {report.days_cross_checked} days, {status}")
    lines.extend(f"    {mismatch}" for mismatch in report.mismatches[:max_listed])
    if len(report.mismatches) > max_listed:
        lines.append(f"    ... and {len(report.mismatches) - max_listed} more")
    return "\n".join(lines)


def run(client: Client, symbols: list[str], repair: bool) -> list[SymbolReport]:
    today = datetime.now(UTC).date()
    reports = []
    with httpx.Client(timeout=30) as http:
        for symbol in symbols:
            report = check_symbol(client, http, symbol, today, repair)
            if report is not None:
                reports.append(report)
    return reports
