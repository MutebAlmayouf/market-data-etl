from datetime import UTC, datetime

from market_data_etl.crypto_market_data import TradeBuffer, TradeRow, to_row

# Shape of one message from the combined stream (/stream?streams=...).
SAMPLE_MESSAGE = {
    "stream": "btcusdt@trade",
    "data": {
        "e": "trade",
        "E": 1767225600123,
        "s": "BTCUSDT",
        "t": 5000000001,
        "p": "97250.12000000",
        "q": "0.00150000",
        "T": 1767225600120,
        "m": True,
        "M": True,
    },
}


def make_row(trade_id: int = 1) -> TradeRow:
    return ("BTCUSDT", trade_id, datetime(2026, 1, 1, tzinfo=UTC), 1.0, 1.0, False)


def test_to_row_maps_fields_and_types() -> None:
    assert to_row(SAMPLE_MESSAGE) == (
        "BTCUSDT",
        5000000001,
        datetime(2026, 1, 1, 0, 0, 0, 120000, tzinfo=UTC),
        97250.12,
        0.0015,
        True,
    )


def test_to_row_trade_time_is_utc() -> None:
    row = to_row(SAMPLE_MESSAGE)
    assert row is not None
    assert row[2].tzinfo is UTC


def test_to_row_ignores_non_trade_messages() -> None:
    assert to_row({"result": None, "id": 1}) is None
    assert to_row({"stream": "x", "data": {"e": "aggTrade"}}) is None


def test_empty_buffer_is_never_due() -> None:
    buffer = TradeBuffer(batch_size=2, flush_interval_seconds=1.0)
    assert not buffer.is_flush_due(now=1000.0)


def test_flush_due_when_full() -> None:
    buffer = TradeBuffer(batch_size=2, flush_interval_seconds=1.0)
    buffer.add(make_row(1), now=0.0)
    assert not buffer.is_flush_due(now=0.1)
    buffer.add(make_row(2), now=0.1)
    assert buffer.is_flush_due(now=0.1)


def test_flush_due_when_oldest_row_is_old() -> None:
    buffer = TradeBuffer(batch_size=100, flush_interval_seconds=1.0)
    buffer.add(make_row(1), now=10.0)
    buffer.add(make_row(2), now=10.9)
    assert not buffer.is_flush_due(now=10.9)
    assert buffer.is_flush_due(now=11.0)


def test_take_all_empties_buffer() -> None:
    buffer = TradeBuffer()
    buffer.add(make_row(1), now=0.0)
    assert buffer.take_all() == [make_row(1)]
    assert buffer.rows == []
    assert not buffer.is_flush_due(now=100.0)


def test_put_back_keeps_failed_rows_first() -> None:
    buffer = TradeBuffer()
    buffer.add(make_row(1), now=0.0)
    failed = buffer.take_all()
    buffer.add(make_row(2), now=1.0)
    buffer.put_back(failed, now=1.0)
    assert [row[1] for row in buffer.rows] == [1, 2]
