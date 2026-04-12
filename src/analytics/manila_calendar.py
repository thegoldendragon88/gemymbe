"""Asia/Manila calendar helpers for stats tables keyed by business day."""

from datetime import datetime, timedelta, timezone
from zoneinfo import ZoneInfo

MANILA_TZ = ZoneInfo("Asia/Manila")


def manila_days_in_half_open_utc_range(
    start_utc: datetime,
    end_utc: datetime,
) -> list[str]:
    """
    YYYY-MM-DD for each Asia/Manila calendar day overlapping [start_utc, end_utc)
    (end exclusive). Matches OrderCountsDaily.day-style day keys.
    """
    if end_utc <= start_utc:
        return []
    s = (
        start_utc.astimezone(timezone.utc)
        if start_utc.tzinfo
        else start_utc.replace(tzinfo=timezone.utc)
    )
    e = (
        end_utc.astimezone(timezone.utc)
        if end_utc.tzinfo
        else end_utc.replace(tzinfo=timezone.utc)
    )
    if e <= s:
        return []
    first = s.astimezone(MANILA_TZ).date()
    last = (e - timedelta(microseconds=1)).astimezone(MANILA_TZ).date()
    out: list[str] = []
    d = first
    while d <= last:
        out.append(d.strftime("%Y-%m-%d"))
        d += timedelta(days=1)
    return out


def manila_days_inclusive_through(
    start: datetime,
    end_inclusive: datetime,
) -> list[str]:
    """
    Manila calendar days from start through end_inclusive's Manila date (inclusive).
    """
    s = (
        start.astimezone(timezone.utc)
        if start.tzinfo
        else start.replace(tzinfo=timezone.utc)
    )
    e_inc = (
        end_inclusive.astimezone(timezone.utc)
        if end_inclusive.tzinfo
        else end_inclusive.replace(tzinfo=timezone.utc)
    )
    last_m = e_inc.astimezone(MANILA_TZ).date()
    day_end = (
        datetime.combine(last_m, datetime.min.time(), tzinfo=MANILA_TZ)
        + timedelta(days=1)
    )
    end_exclusive = day_end.astimezone(timezone.utc)
    return manila_days_in_half_open_utc_range(s, end_exclusive)
