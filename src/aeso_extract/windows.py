"""Plan the date windows each extraction run asks the API for.

AESO's windowed endpoints take Mountain-time calendar days, with both ends included.
Scheduled runs re-read a short rolling window (default: the last 3 days through today),
because an hour's pool price is provisional until the hour settles. The pipeline keeps
the latest version of each hour, so overlapping windows are safe and self-correcting.
Backfills are split into chunks so a single request never gets too large.
"""

from __future__ import annotations

from datetime import date, datetime, timedelta
from zoneinfo import ZoneInfo

MARKET_TZ = ZoneInfo("America/Edmonton")
DEFAULT_MAX_DAYS_PER_REQUEST = 31


def market_today(now: datetime | None = None) -> date:
    """Today's date in Alberta market time (America/Edmonton)."""
    now = now or datetime.now(tz=MARKET_TZ)
    if now.tzinfo is None:
        raise ValueError("now must be timezone-aware")
    return now.astimezone(MARKET_TZ).date()


def rolling_window(lookback_days: int, now: datetime | None = None) -> tuple[date, date]:
    """Window covering the last ``lookback_days`` days through today (market time)."""
    if lookback_days < 0:
        raise ValueError("lookback_days must be >= 0")
    end = market_today(now)
    return end - timedelta(days=lookback_days), end


def plan_windows(
    start: date, end: date, max_days: int = DEFAULT_MAX_DAYS_PER_REQUEST
) -> list[tuple[date, date]]:
    """Split ``start``..``end`` (inclusive) into consecutive chunks of at most ``max_days``."""
    if end < start:
        raise ValueError(f"end ({end}) is before start ({start})")
    if max_days < 1:
        raise ValueError("max_days must be >= 1")
    windows = []
    chunk_start = start
    while chunk_start <= end:
        chunk_end = min(chunk_start + timedelta(days=max_days - 1), end)
        windows.append((chunk_start, chunk_end))
        chunk_start = chunk_end + timedelta(days=1)
    return windows
