"""Trading sessions for exchanges that open and close (NYSE now, Tadawul later).

A "session" is one trading day, named by its date in the exchange's own time zone.
Holidays, weekends and early closes come from the `exchange-calendars` package.
"""

from datetime import date, datetime, timedelta
from functools import cached_property
from zoneinfo import ZoneInfo

import exchange_calendars

# How far back sessions are known. Backfills never need anything older.
CALENDAR_START = "2000-01-01"


class ExchangeCalendar:
    def __init__(self, code: str) -> None:
        self.code = code  # ISO market code, e.g. "XNYS" for the New York Stock Exchange

    @cached_property
    def _calendar(self) -> exchange_calendars.ExchangeCalendar:
        # Built on first use: it takes about a second, so importing this module stays fast.
        return exchange_calendars.get_calendar(self.code, start=CALENDAR_START)

    @cached_property
    def timezone(self) -> ZoneInfo:
        return ZoneInfo(str(self._calendar.tz))

    def sessions(self, start: date, end: date) -> list[date]:
        """Trading days from start to end, both included."""
        for value in (start, end):
            # datetime is a subclass of date; a time of day here is almost always a bug.
            if isinstance(value, datetime):
                raise TypeError(f"sessions() takes dates, not datetimes: {value!r}")
        if start > end:
            raise ValueError(f"start {start} is after end {end}")
        return [ts.date() for ts in self._calendar.sessions_in_range(start, end)]

    def latest_available_session(self, now: datetime) -> date:
        """The newest session whose data can be fetched at `now`.

        A session counts as published from midnight (exchange time) after it,
        so at 23:59 on a trading day the answer is still the day before.
        """
        if now.tzinfo is None or now.utcoffset() is None:
            raise ValueError(f"now must be timezone-aware, got naive {now!r}")
        local_date = now.astimezone(self.timezone).date()
        yesterday = local_date - timedelta(days=1)
        session: date = self._calendar.date_to_session(yesterday, direction="previous").date()
        return session


NYSE = ExchangeCalendar("XNYS")
