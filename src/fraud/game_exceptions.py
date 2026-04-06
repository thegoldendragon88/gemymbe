"""Game exception service — fetch and cache exempt game names."""

import time
from typing import TYPE_CHECKING

from sqlalchemy import select

from src.core.logging import get_logger
from src.models.game_exception import GameException

if TYPE_CHECKING:
    from sqlalchemy.ext.asyncio import AsyncSession

logger = get_logger(__name__)

_cache: tuple[list[str], float] | None = None
CACHE_TTL_SECONDS = 60


def _is_cache_valid() -> bool:
    if _cache is None:
        return False
    _, ts = _cache
    return (time.monotonic() - ts) < CACHE_TTL_SECONDS


def invalidate_cache() -> None:
    global _cache
    _cache = None


async def get_exempt_game_names(session: "AsyncSession") -> list[str]:
    global _cache
    if _is_cache_valid() and _cache is not None:
        return _cache[0]

    query = select(GameException.game_name).order_by(GameException.game_name)
    result = await session.execute(query)
    names = [row[0] for row in result.all()]

    _cache = (names, time.monotonic())
    return names


def apply_exempt_filter(query, exempt_names: list[str]):
    if not exempt_names:
        return query
    from src.models.detected_bet_log import DetectedBetLog
    return query.where(DetectedBetLog.game_name.notin_(exempt_names))
