"""Parse Triton datetime strings (naive local → timezone-aware)."""

from datetime import datetime

from zoneinfo import ZoneInfo


def parse_triton_datetime(
    value: str | datetime | None,
    tz_name: str,
) -> datetime | None:
    if value is None:
        return None
    if isinstance(value, datetime):
        if value.tzinfo is None:
            return value.replace(tzinfo=ZoneInfo(tz_name))
        return value
    if not isinstance(value, str):
        return None
    s = value.strip()
    if s.endswith("Z"):
        return datetime.fromisoformat(s.replace("Z", "+00:00"))
    if "+" in s[10:] or (len(s) > 10 and s.endswith(("+00:00",))):
        return datetime.fromisoformat(s)
    for fmt in ("%Y-%m-%d %H:%M:%S", "%Y-%m-%d %H:%M:%S.%f"):
        try:
            dt = datetime.strptime(s[:26], fmt)
            return dt.replace(tzinfo=ZoneInfo(tz_name))
        except ValueError:
            continue
    try:
        return datetime.fromisoformat(s)
    except ValueError:
        return None
