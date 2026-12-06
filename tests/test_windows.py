from datetime import date, datetime, timezone

import pytest

from aeso_extract.windows import market_today, plan_windows, rolling_window


def test_market_today_uses_edmonton_time():
    # 03:00 UTC on Jan 2 is still Jan 1 in Edmonton (UTC-7).
    assert market_today(datetime(2026, 1, 2, 3, 0, tzinfo=timezone.utc)) == date(2026, 1, 1)


def test_market_today_rejects_naive_datetimes():
    with pytest.raises(ValueError):
        market_today(datetime(2026, 1, 2, 3, 0))


def test_rolling_window_includes_today():
    now = datetime(2026, 12, 5, 20, 0, tzinfo=timezone.utc)
    assert rolling_window(3, now) == (date(2026, 12, 2), date(2026, 12, 5))


def test_rolling_window_rejects_negative_lookback():
    with pytest.raises(ValueError):
        rolling_window(-1)


def test_plan_windows_chunks_without_gaps_or_overlap():
    windows = plan_windows(date(2024, 1, 1), date(2024, 3, 15), max_days=31)
    assert windows[0] == (date(2024, 1, 1), date(2024, 1, 31))
    assert windows[-1][1] == date(2024, 3, 15)
    for (_, prev_end), (next_start, _) in zip(windows, windows[1:], strict=False):
        assert (next_start - prev_end).days == 1
    assert all((e - s).days < 31 for s, e in windows)


def test_plan_windows_single_day():
    day = date(2025, 6, 1)
    assert plan_windows(day, day) == [(day, day)]


def test_plan_windows_rejects_reversed_range():
    with pytest.raises(ValueError):
        plan_windows(date(2025, 6, 2), date(2025, 6, 1))
