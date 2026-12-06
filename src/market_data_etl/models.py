"""Plain data types shared by sources, checks and stores."""

from dataclasses import dataclass
from datetime import date
from enum import StrEnum


class Market(StrEnum):
    US = "us"
    TASI = "tasi"


@dataclass(frozen=True)
class DailyBar:
    """One symbol's trading day, NOT adjusted for splits. Matches table bars_daily."""

    market: Market
    symbol: str
    trade_date: date
    open: float
    high: float
    low: float
    close: float
    volume: float
    vwap: float | None
    trade_count: int | None
    source: str


@dataclass(frozen=True)
class Split:
    """A share split. 2-for-1 is split_from=1, split_to=2. Matches table splits."""

    market: Market
    symbol: str
    execution_date: date
    split_from: float
    split_to: float
    source: str
