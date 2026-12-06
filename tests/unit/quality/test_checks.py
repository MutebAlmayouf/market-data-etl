import math
from datetime import date

import pytest

from market_data_etl.models import DailyBar, Market
from market_data_etl.quality.checks import (
    check_dropped_fraction,
    check_not_empty,
    check_symbol_count,
    is_impossible,
    run_checks,
    split_duplicates,
)
from market_data_etl.quality.report import Severity

SESSION = date(2026, 12, 4)


def bar(
    symbol: str = "AAPL",
    *,
    open: float = 100.0,
    high: float = 105.0,
    low: float = 98.0,
    close: float = 103.0,
    volume: float = 1_000_000.0,
) -> DailyBar:
    """A valid bar by default; pass a price to break it."""
    return DailyBar(
        market=Market.US,
        symbol=symbol,
        trade_date=SESSION,
        open=open,
        high=high,
        low=low,
        close=close,
        volume=volume,
        vwap=102.0,
        trade_count=5000,
        source="massive",
    )


def many(count: int) -> list[DailyBar]:
    return [bar(f"S{i:05d}") for i in range(count)]


# --- empty session ----------------------------------------------------------------


def test_bars_present_is_fine() -> None:
    assert check_not_empty([bar()]) is None


def test_empty_session_is_quarantined() -> None:
    issue = check_not_empty([])

    assert issue is not None
    assert issue.severity is Severity.QUARANTINE


# --- duplicates ---------------------------------------------------------------------


def test_unique_symbols_are_all_kept() -> None:
    kept, dropped = split_duplicates([bar("AAA"), bar("BBB")])

    assert [b.symbol for b in kept] == ["AAA", "BBB"]
    assert dropped == []


def test_exact_copies_keep_one() -> None:
    kept, dropped = split_duplicates([bar("AAA"), bar("AAA")])

    assert kept == [bar("AAA")]
    assert dropped == [bar("AAA")]


def test_conflicting_duplicates_drop_the_symbol() -> None:
    kept, dropped = split_duplicates([bar("AAA", close=103.0), bar("AAA", close=99.0), bar("BBB")])

    assert [b.symbol for b in kept] == ["BBB"]
    assert len(dropped) == 2


# --- impossible OHLC ----------------------------------------------------------------


def test_normal_bar_is_possible() -> None:
    assert not is_impossible(bar())


def test_flat_bar_is_possible() -> None:
    # A halted or illiquid stock can print one price all day, with zero volume.
    assert not is_impossible(bar(open=10.0, high=10.0, low=10.0, close=10.0, volume=0.0))


@pytest.mark.parametrize(
    "broken",
    [
        pytest.param(bar(high=97.0), id="high below low"),
        pytest.param(bar(high=102.0), id="high below close"),
        pytest.param(bar(low=101.0), id="low above open"),
        pytest.param(bar(open=0.0, low=0.0), id="zero price"),
        pytest.param(bar(close=-1.0, low=-1.0), id="negative price"),
        pytest.param(bar(close=math.nan), id="not a number"),
        pytest.param(bar(high=math.inf), id="infinite"),
        pytest.param(bar(volume=-5.0), id="negative volume"),
    ],
)
def test_impossible_bars_are_caught(broken: DailyBar) -> None:
    assert is_impossible(broken)


# --- dropped fraction ---------------------------------------------------------------


def test_nothing_dropped_is_fine() -> None:
    assert check_dropped_fraction(100, []) is None


def test_up_to_one_percent_dropped_warns() -> None:
    issue = check_dropped_fraction(100, [bar("BAD")])  # exactly 1%

    assert issue is not None
    assert issue.severity is Severity.WARN
    assert "BAD" in issue.message


def test_over_one_percent_dropped_quarantines() -> None:
    issue = check_dropped_fraction(100, [bar("BAD1"), bar("BAD2")])  # 2%

    assert issue is not None
    assert issue.severity is Severity.QUARANTINE


def test_long_symbol_lists_are_shortened() -> None:
    issue = check_dropped_fraction(10, many(25))

    assert issue is not None
    assert "and 15 more" in issue.message


# --- symbol count ---------------------------------------------------------------------

RECENT = [10_000, 10_100, 9_900, 10_050, 9_950]  # median 10,000


def test_usual_symbol_count_is_fine() -> None:
    assert check_symbol_count(9_500, RECENT) is None


def test_below_80_percent_warns() -> None:
    issue = check_symbol_count(7_900, RECENT)

    assert issue is not None
    assert issue.severity is Severity.WARN


def test_below_50_percent_quarantines() -> None:
    issue = check_symbol_count(4_900, RECENT)

    assert issue is not None
    assert issue.severity is Severity.QUARANTINE


def test_too_little_history_skips_the_check() -> None:
    assert check_symbol_count(10, RECENT[:4]) is None


# --- run_checks: the rules together ------------------------------------------------


def test_clean_session_loads_everything() -> None:
    bars = many(200)

    report = run_checks(SESSION, bars, recent_counts=[200] * 5)

    assert report.issues == ()
    assert not report.should_quarantine
    assert list(report.bars) == bars
    assert report.summary() == "2026-12-04: OK, 200 bars"


def test_one_bad_row_is_dropped_and_the_session_still_loads() -> None:
    bars = [*many(199), bar("BAD", high=1.0)]

    report = run_checks(SESSION, bars, recent_counts=[200] * 5)

    assert not report.should_quarantine
    assert len(report.bars) == 199
    assert [b.symbol for b in report.dropped] == ["BAD"]
    assert "[warn] bad_rows" in report.summary()


def test_many_bad_rows_quarantine_the_session() -> None:
    bars = [*many(190), *(bar(f"BAD{i}", high=1.0) for i in range(10))]  # 5% bad

    report = run_checks(SESSION, bars, recent_counts=[200] * 5)

    assert report.should_quarantine


def test_empty_session_is_quarantined_with_nothing_to_load() -> None:
    report = run_checks(SESSION, [], recent_counts=[200] * 5)

    assert report.should_quarantine
    assert report.bars == ()


def test_partial_session_is_quarantined() -> None:
    report = run_checks(SESSION, many(80), recent_counts=[200] * 5)  # 40% of usual

    assert report.should_quarantine
    assert "symbol_count" in report.summary()


def test_first_ever_load_has_no_history_and_still_loads() -> None:
    report = run_checks(SESSION, many(80), recent_counts=[])

    assert not report.should_quarantine
