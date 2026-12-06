from copy import deepcopy
from datetime import UTC, datetime
from typing import Any

from market_data_etl.sources.binance.parsing import (
    BarRow,
    csv_row_to_row,
    kline_message_to_row,
    rest_kline_to_row,
    timestamp_to_datetime,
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


# A bulk-file CSV line is the REST array as text. Before 2025 the time is in milliseconds,
# from 2025-01-01 Binance writes microseconds.
CSV_FIELDS_MS = [str(value) for value in REST_KLINE]
CSV_FIELDS_US = ["1767225600000000", *CSV_FIELDS_MS[1:6], "1767225659999999", *CSV_FIELDS_MS[7:]]


def test_csv_row_in_milliseconds() -> None:
    assert csv_row_to_row("BTCUSDT", CSV_FIELDS_MS) == EXPECTED_ROW


def test_csv_row_in_microseconds_gives_the_same_bar() -> None:
    assert csv_row_to_row("BTCUSDT", CSV_FIELDS_US) == EXPECTED_ROW


def test_csv_header_line_is_skipped() -> None:
    header = ["open_time", "open", "high", "low", "close", "volume", "close_time"]
    assert csv_row_to_row("BTCUSDT", header) is None


def test_timestamp_units_are_detected() -> None:
    expected = datetime(2017, 8, 17, 4, 0, tzinfo=UTC)  # first BTCUSDT bar on Binance
    assert timestamp_to_datetime(1502942400000) == expected
    assert timestamp_to_datetime(1502942400000000) == expected
