"""Quality rules for one session of daily bars. Pure functions: no I/O, no clock.

Row problems (a bad bar, a duplicated symbol) remove those rows and warn.
Session problems (no data, too many bad rows, far too few symbols) quarantine the
whole session, so a partial or broken day never reaches bars_daily.
"""

import math
from collections import defaultdict
from datetime import date
from statistics import median

from market_data_etl.models import DailyBar
from market_data_etl.quality.report import Issue, QualityReport, Severity, format_symbols

MAX_DROPPED_FRACTION = 0.01  # above 1% bad rows, the whole session is suspect
SYMBOL_COUNT_WARN_RATIO = 0.80  # fewer than 80% of the usual symbols: worth a look
SYMBOL_COUNT_QUARANTINE_RATIO = 0.50  # fewer than half: the source sent a partial day
MIN_HISTORY_SESSIONS = 5  # too little history (first loads) makes a median meaningless


def check_not_empty(bars: list[DailyBar]) -> Issue | None:
    """A trading session with no bars means the source isn't ready or failed."""
    if bars:
        return None
    return Issue("empty_session", Severity.QUARANTINE, "the source returned no bars")


def split_duplicates(bars: list[DailyBar]) -> tuple[list[DailyBar], list[DailyBar]]:
    """Return (kept, dropped).

    Exact copies of a bar keep one copy. A symbol with *different* bars is ambiguous
    (we can't tell which is right), so all of its rows are dropped.
    """
    by_symbol: dict[str, list[DailyBar]] = defaultdict(list)
    for bar in bars:
        by_symbol[bar.symbol].append(bar)

    kept: list[DailyBar] = []
    dropped: list[DailyBar] = []
    for rows in by_symbol.values():
        if len(set(rows)) == 1:
            kept.append(rows[0])
            dropped.extend(rows[1:])  # exact copies: harmless, but recorded
        else:
            dropped.extend(rows)
    return kept, dropped


def is_impossible(bar: DailyBar) -> bool:
    """True if no real trading day could produce these numbers."""
    prices = (bar.open, bar.high, bar.low, bar.close)
    if not all(math.isfinite(price) and price > 0 for price in prices):
        return True
    if not math.isfinite(bar.volume) or bar.volume < 0:
        return True
    return bar.high < max(bar.open, bar.close, bar.low) or bar.low > min(bar.open, bar.close)


def check_dropped_fraction(total: int, dropped: list[DailyBar]) -> Issue | None:
    if not dropped:
        return None
    fraction = len(dropped) / total
    symbols = format_symbols(sorted({bar.symbol for bar in dropped}))
    message = f"dropped {len(dropped)} of {total} rows ({fraction:.2%}): {symbols}"
    if fraction > MAX_DROPPED_FRACTION:
        return Issue("bad_rows", Severity.QUARANTINE, message)
    return Issue("bad_rows", Severity.WARN, message)


def check_symbol_count(count: int, recent_counts: list[int]) -> Issue | None:
    """Compare today's symbol count with the median of recent sessions."""
    if len(recent_counts) < MIN_HISTORY_SESSIONS:
        return None
    usual = median(recent_counts)
    ratio = count / usual
    message = f"{count} symbols vs a recent median of {usual:.0f} ({ratio:.0%})"
    if ratio < SYMBOL_COUNT_QUARANTINE_RATIO:
        return Issue("symbol_count", Severity.QUARANTINE, message)
    if ratio < SYMBOL_COUNT_WARN_RATIO:
        return Issue("symbol_count", Severity.WARN, message)
    return None


def run_checks(session: date, bars: list[DailyBar], recent_counts: list[int]) -> QualityReport:
    """Every rule, in order, for one session.

    `recent_counts` holds the symbol counts of the last loaded sessions (any order).
    """
    empty = check_not_empty(bars)
    if empty is not None:
        return QualityReport(session, bars=(), dropped=(), issues=(empty,))

    kept, duplicates = split_duplicates(bars)
    impossible = [bar for bar in kept if is_impossible(bar)]
    kept = [bar for bar in kept if not is_impossible(bar)]
    dropped = duplicates + impossible

    issues = [
        issue
        for issue in (
            check_dropped_fraction(len(bars), dropped),
            check_symbol_count(len(kept), recent_counts),
        )
        if issue is not None
    ]
    return QualityReport(session, tuple(kept), tuple(dropped), tuple(issues))
