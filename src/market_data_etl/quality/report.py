"""What the quality checks found for one session, and what the pipeline should do about it.

Two outcomes, never a crash:
- WARN: load the session; the issue is recorded in etl_runs for a person to read.
- QUARANTINE: load nothing; keep the raw file; the next daily run fetches the session
  again. Consumers (bots, agents) only ever read bars_daily, so they never see it.
"""

from dataclasses import dataclass
from datetime import date
from enum import StrEnum

from market_data_etl.models import DailyBar

MAX_SYMBOLS_IN_MESSAGE = 10


class Severity(StrEnum):
    WARN = "warn"
    QUARANTINE = "quarantine"


@dataclass(frozen=True)
class Issue:
    check: str  # short machine name, e.g. "impossible_ohlc"
    severity: Severity
    message: str


@dataclass(frozen=True)
class QualityReport:
    session: date
    bars: tuple[DailyBar, ...]  # what to load: bad rows already removed
    dropped: tuple[DailyBar, ...]  # rows removed by the checks, kept for the record
    issues: tuple[Issue, ...]

    @property
    def should_quarantine(self) -> bool:
        return any(issue.severity is Severity.QUARANTINE for issue in self.issues)

    def summary(self) -> str:
        """One line for etl_runs.message and logs."""
        if not self.issues:
            return f"{self.session}: OK, {len(self.bars)} bars"
        parts = "; ".join(f"[{i.severity}] {i.check}: {i.message}" for i in self.issues)
        return f"{self.session}: {parts}"


def format_symbols(symbols: list[str]) -> str:
    """'AAA, BBB and 3 more' so one bad day can't produce a 10,000-symbol message."""
    shown = ", ".join(sorted(symbols)[:MAX_SYMBOLS_IN_MESSAGE])
    hidden = len(symbols) - MAX_SYMBOLS_IN_MESSAGE
    return f"{shown} and {hidden} more" if hidden > 0 else shown
