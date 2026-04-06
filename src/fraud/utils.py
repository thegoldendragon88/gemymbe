"""Utility functions for fraud detection: time ranges and detection ID generation."""

import hashlib
from datetime import datetime, timedelta
from decimal import Decimal
from zoneinfo import ZoneInfo

from src.schemas.detected_bet_log import TimeRangePreset


def get_time_range(
    preset: TimeRangePreset,
    tz: str = "UTC",
) -> tuple[datetime | None, datetime | None]:
    now = datetime.now(ZoneInfo(tz))
    today_start = now.replace(hour=0, minute=0, second=0, microsecond=0)

    match preset:
        case TimeRangePreset.HOUR_1:
            return (now - timedelta(hours=1), now)
        case TimeRangePreset.HOUR_3:
            return (now - timedelta(hours=3), now)
        case TimeRangePreset.TODAY:
            return (today_start, now)
        case TimeRangePreset.YESTERDAY:
            return (today_start - timedelta(days=1), today_start)
        case TimeRangePreset.THIS_WEEK:
            return (today_start - timedelta(days=now.weekday()), now)
        case TimeRangePreset.LAST_WEEK:
            week_start = today_start - timedelta(days=now.weekday())
            return (week_start - timedelta(weeks=1), week_start)
        case TimeRangePreset.THIS_MONTH:
            return (today_start.replace(day=1), now)
        case TimeRangePreset.LAST_MONTH:
            month_start = today_start.replace(day=1)
            last_month_end = month_start - timedelta(days=1)
            return (last_month_end.replace(day=1), month_start)
        case TimeRangePreset.CUSTOM | _:
            return (None, None)


def generate_detection_id(
    player_1: str,
    player_2: str,
    bet_time: datetime,
    bet_id: str,
    match_id: str | None,
) -> str:
    sorted_players = sorted([player_1, player_2])
    canonical = "|".join([
        sorted_players[0],
        sorted_players[1],
        bet_time.isoformat(),
        bet_id,
        match_id or "",
    ])
    return hashlib.sha256(canonical.encode()).hexdigest()


def format_decimal(value: Decimal | float | None, default: str = "0.00") -> str:
    if value is None:
        return default
    return f"{Decimal(value):.2f}"
