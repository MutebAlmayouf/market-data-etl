from datetime import UTC, date, datetime

from market_data_etl.pipelines.crypto_backfill import split_off_minute_bars
from market_data_etl.sources.binance.parsing import BarRow


def bar(open_time: datetime) -> BarRow:
    return ("BTCUSDT", open_time, 1.0, 2.0, 0.5, 1.5, 10.0, 15.0, 7, 4.0, 6.0)


def test_bars_off_the_minute_are_dropped_and_their_days_refetched() -> None:
    good = bar(datetime(2017, 12, 4, 0, 0, tzinfo=UTC))
    shifted = [
        bar(datetime(2017, 12, 5, 0, 0, 20, tzinfo=UTC)),
        bar(datetime(2017, 12, 5, 0, 1, 20, tzinfo=UTC)),
        bar(datetime(2017, 12, 6, 0, 0, 14, tzinfo=UTC)),
    ]

    on_minute, off_days = split_off_minute_bars([good, *shifted])

    assert on_minute == [good]
    assert off_days == [date(2017, 12, 5), date(2017, 12, 6)]
