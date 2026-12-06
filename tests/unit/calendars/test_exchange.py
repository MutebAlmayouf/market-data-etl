from datetime import UTC, date, datetime, timedelta, timezone
from zoneinfo import ZoneInfo

import pytest

from market_data_etl.calendars.exchange import NYSE

NEW_YORK = ZoneInfo("America/New_York")
RIYADH = timezone(timedelta(hours=3))


def ny(
    year: int, month: int, day: int, hour: int = 0, minute: int = 0, second: int = 0
) -> datetime:
    return datetime(year, month, day, hour, minute, second, tzinfo=NEW_YORK)


# --- sessions() ---------------------------------------------------------------


def test_thanksgiving_week_skips_thursday_keeps_half_day_friday() -> None:
    # Thanksgiving is Thu 26 Nov 2026; Fri 27 Nov is an early close but still a session.
    assert NYSE.sessions(date(2026, 11, 23), date(2026, 11, 29)) == [
        date(2026, 11, 23),
        date(2026, 11, 24),
        date(2026, 11, 25),
        date(2026, 11, 27),
    ]


def test_christmas_week_skips_christmas_day() -> None:
    # Christmas 2026 is a Friday; Christmas Eve is an early close but still a session.
    assert NYSE.sessions(date(2026, 12, 21), date(2026, 12, 28)) == [
        date(2026, 12, 21),
        date(2026, 12, 22),
        date(2026, 12, 23),
        date(2026, 12, 24),
        date(2026, 12, 28),
    ]


def test_weekend_has_no_sessions() -> None:
    assert NYSE.sessions(date(2026, 12, 5), date(2026, 12, 6)) == []


def test_sessions_includes_both_ends() -> None:
    assert NYSE.sessions(date(2026, 12, 4), date(2026, 12, 4)) == [date(2026, 12, 4)]


def test_sessions_rejects_datetimes() -> None:
    with pytest.raises(TypeError, match="dates, not datetimes"):
        NYSE.sessions(datetime(2026, 12, 1, tzinfo=UTC), date(2026, 12, 4))


def test_sessions_rejects_reversed_range() -> None:
    with pytest.raises(ValueError, match="after end"):
        NYSE.sessions(date(2026, 12, 4), date(2026, 12, 1))


# --- latest_available_session() -----------------------------------------------


def test_trading_day_is_not_available_until_midnight() -> None:
    # Thu 3 Dec 2026 and Fri 4 Dec 2026 are normal sessions.
    assert NYSE.latest_available_session(ny(2026, 12, 4, 23, 59, 59)) == date(2026, 12, 3)
    assert NYSE.latest_available_session(ny(2026, 12, 5, 0, 0, 0)) == date(2026, 12, 4)


def test_weekend_and_monday_morning_return_friday() -> None:
    assert NYSE.latest_available_session(ny(2026, 12, 5, 12)) == date(2026, 12, 4)  # Saturday
    assert NYSE.latest_available_session(ny(2026, 12, 6, 12)) == date(2026, 12, 4)  # Sunday
    assert NYSE.latest_available_session(ny(2026, 12, 7, 9)) == date(2026, 12, 4)  # Monday


def test_day_after_thanksgiving_returns_wednesday() -> None:
    assert NYSE.latest_available_session(ny(2026, 11, 27, 10)) == date(2026, 11, 25)


def test_day_after_christmas_returns_christmas_eve() -> None:
    assert NYSE.latest_available_session(ny(2026, 12, 26, 10)) == date(2026, 12, 24)


def test_same_utc_time_differs_across_daylight_saving() -> None:
    # 04:30 UTC is 00:30 New York in summer (EDT, UTC-4) but 23:30 the evening before
    # in winter (EST, UTC-5). So the same UTC clock time gives different answers.
    summer = datetime(2026, 7, 15, 4, 30, tzinfo=UTC)  # Wed; Tue 14 Jul just published
    winter = datetime(2026, 1, 14, 4, 30, tzinfo=UTC)  # Wed; still Tue evening in NY

    assert NYSE.latest_available_session(summer) == date(2026, 7, 14)
    assert NYSE.latest_available_session(winter) == date(2026, 1, 12)


def test_scheduled_run_time_works_all_year() -> None:
    # The daily job runs at 05:15 UTC, Tuesday to Saturday: after NY midnight in both seasons.
    assert NYSE.latest_available_session(datetime(2026, 7, 15, 5, 15, tzinfo=UTC)) == date(
        2026, 7, 14
    )
    assert NYSE.latest_available_session(datetime(2026, 1, 14, 5, 15, tzinfo=UTC)) == date(
        2026, 1, 13
    )


def test_accepts_any_timezone() -> None:
    # 08:00 in Riyadh on Sat 5 Dec = 00:00 in New York on Sat 5 Dec.
    assert NYSE.latest_available_session(datetime(2026, 12, 5, 8, 0, tzinfo=RIYADH)) == date(
        2026, 12, 4
    )


def test_rejects_naive_datetime() -> None:
    with pytest.raises(ValueError, match="timezone-aware"):
        NYSE.latest_available_session(datetime(2026, 12, 5, 12))  # noqa: DTZ001
