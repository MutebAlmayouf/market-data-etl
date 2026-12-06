from copy import deepcopy
from datetime import UTC, datetime
from typing import Any

from market_data_etl.crypto_market_data import (
    BarRow,
    RowBuffer,
    kline_message_to_row,
    rest_kline_to_row,
)

# One closed 1m bar, 2026-01-01 00:00 UTC, as the combined stream sends it.
CLOSED_KLINE_MESSAGE: dict[str, Any] = {
    "stream": "btcusdt@kline_1m",
    "data": {
        "e": "kline",
        "E": 1767225660005,
        "s": "BTCUSDT",
        "k": {
            "t": 1767225600000,
            "T": 1767225659999,
            "s": "BTCUSDT",
            "i": "1m",
            "f": 100,
            "L": 1366,
            "o": "46161.00000000",
            "c": "46153.51000000",
            "h": "46174.58000000",
            "l": "46128.33000000",
            "v": "16.65899000",
            "n": 1267,
            "x": True,
            "q": "768926.54876290",
            "V": "3.70317000",
            "Q": "170913.97547730",
            "B": "0",
        },
    },
}

# The same bar as REST /api/v3/klines returns it.
REST_KLINE = [
    1767225600000,
    "46161.00000000",
    "46174.58000000",
    "46128.33000000",
    "46153.51000000",
    "16.65899000",
    1767225659999,
    "768926.54876290",
    1267,
    "3.70317000",
    "170913.97547730",
    "0",
]

EXPECTED_ROW: BarRow = (
    "BTCUSDT",
    datetime(2026, 1, 1, tzinfo=UTC),
    46161.0,
    46174.58,
    46128.33,
    46153.51,
    16.65899,
    768926.5487629,
    1267,
    3.70317,
    170913.9754773,
)


def make_row(minute: int = 0) -> BarRow:
    return ("BTCUSDT", datetime(2026, 1, 1, 0, minute, tzinfo=UTC), *EXPECTED_ROW[2:])


def test_closed_kline_maps_every_field() -> None:
    assert kline_message_to_row(CLOSED_KLINE_MESSAGE) == EXPECTED_ROW


def test_open_time_is_utc() -> None:
    row = kline_message_to_row(CLOSED_KLINE_MESSAGE)
    assert row is not None
    assert row[1].tzinfo is UTC


def test_open_kline_is_skipped() -> None:
    message = deepcopy(CLOSED_KLINE_MESSAGE)
    message["data"]["k"]["x"] = False
    assert kline_message_to_row(message) is None


def test_non_kline_messages_are_skipped() -> None:
    assert kline_message_to_row({"result": None, "id": 1}) is None
    assert kline_message_to_row({"stream": "x", "data": {"e": "trade"}}) is None


def test_rest_kline_matches_stream_kline() -> None:
    assert rest_kline_to_row("BTCUSDT", REST_KLINE) == EXPECTED_ROW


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
