from datetime import date

from market_data_etl.pipelines.crypto_check import (
    compare_daily_bars,
    find_coverage_gaps,
    mismatched_days,
)


def test_complete_days_have_no_gaps() -> None:
    counts = {date(2026, 1, d): 1440 for d in range(1, 6)}

    assert find_coverage_gaps(counts, date(2026, 1, 1), date(2026, 1, 5)) == ([], [])


def test_short_and_missing_days_are_found_but_listing_day_is_ignored() -> None:
    counts = {
        date(2026, 1, 1): 300,  # listing day: trading began part-way through
        date(2026, 1, 2): 1440,
        date(2026, 1, 3): 1380,  # maintenance window
        date(2026, 1, 5): 1440,  # the 4th is missing entirely
    }

    short, missing = find_coverage_gaps(counts, date(2026, 1, 1), date(2026, 1, 5))

    assert short == [(date(2026, 1, 3), 1380)]
    assert missing == [date(2026, 1, 4)]


def test_matching_daily_bars() -> None:
    ours = (100.0, 110.0, 95.0, 105.0, 1234.5678900001)
    theirs = (100.0, 110.0, 95.0, 105.0, 1234.56789)

    assert compare_daily_bars(ours, theirs) == []  # volume rounding is tolerated


def test_different_daily_bars_name_the_fields() -> None:
    ours = (100.0, 110.0, 95.0, 105.0, 1000.0)
    theirs = (100.0, 111.0, 95.0, 105.0, 900.0)

    differences = compare_daily_bars(ours, theirs)

    assert [d.split()[0] for d in differences] == ["high", "volume"]


def test_days_that_differ_or_that_binance_lacks_are_listed() -> None:
    same = (1.0, 2.0, 0.5, 1.5, 10.0)
    ours = {date(2026, 1, 1): same, date(2026, 1, 2): same, date(2026, 1, 3): same}
    theirs = {date(2026, 1, 1): same, date(2026, 1, 2): (1.0, 2.0, 0.5, 1.5, 11.0)}

    assert mismatched_days(ours, theirs) == {
        date(2026, 1, 2): ["volume 10.0 vs 11.0"],
        date(2026, 1, 3): ["Binance has no 1d bar"],
    }
