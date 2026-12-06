from datetime import UTC, datetime

from market_data_etl.pipelines.crypto_stream import RowBuffer, stream_url
from market_data_etl.sources.binance.parsing import BarRow


def make_row(minute: int = 0) -> BarRow:
    return (
        "BTCUSDT",
        datetime(2026, 1, 1, 0, minute, tzinfo=UTC),
        1.0,
        1.0,
        1.0,
        1.0,
        1.0,
        1.0,
        1,
        1.0,
        1.0,
    )


def test_stream_url_subscribes_every_symbol() -> None:
    assert stream_url(["BTCUSDT", "ETHUSDT"]).endswith("btcusdt@kline_1m/ethusdt@kline_1m")


def test_empty_buffer_is_never_due() -> None:
    buffer = RowBuffer(batch_size=2, flush_interval_seconds=1.0)
    assert not buffer.is_flush_due(now=1000.0)


def test_flush_due_when_full() -> None:
    buffer = RowBuffer(batch_size=2, flush_interval_seconds=1.0)
    buffer.add(make_row(1), now=0.0)
    assert not buffer.is_flush_due(now=0.1)
    buffer.add(make_row(2), now=0.1)
    assert buffer.is_flush_due(now=0.1)


def test_flush_due_when_oldest_row_is_old() -> None:
    buffer = RowBuffer(batch_size=100, flush_interval_seconds=1.0)
    buffer.add(make_row(1), now=10.0)
    buffer.add(make_row(2), now=10.9)
    assert not buffer.is_flush_due(now=10.9)
    assert buffer.is_flush_due(now=11.0)


def test_take_all_empties_buffer() -> None:
    buffer = RowBuffer()
    buffer.add(make_row(1), now=0.0)
    assert buffer.take_all() == [make_row(1)]
    assert buffer.rows == []
    assert not buffer.is_flush_due(now=100.0)


def test_put_back_keeps_failed_rows_first() -> None:
    buffer = RowBuffer()
    buffer.add(make_row(1), now=0.0)
    failed = buffer.take_all()
    buffer.add(make_row(2), now=1.0)
    buffer.put_back(failed, now=1.0)
    assert [row[1].minute for row in buffer.rows] == [1, 2]
