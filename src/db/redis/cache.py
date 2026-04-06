"""Redis caching utilities."""

import json
from typing import Any

from src.core.config import settings
from src.core.logging import get_logger
from src.db.redis.client import get_redis_client

logger = get_logger(__name__)


async def cache_get(key: str) -> Any | None:
    try:
        client = get_redis_client()
        value = await client.get(key)
        if value is None:
            return None
        try:
            return json.loads(value)
        except json.JSONDecodeError:
            return value
    except Exception as e:
        logger.warning("Cache get failed key=%s: %s", key, e)
        return None


async def cache_set(key: str, value: Any, ttl: int | None = None) -> bool:
    try:
        client = get_redis_client()
        serialized = value if isinstance(value, str) else json.dumps(value, default=str)
        ttl = ttl or settings.cache_ttl_medium
        await client.setex(key, ttl, serialized)
        return True
    except Exception as e:
        logger.warning("Cache set failed key=%s: %s", key, e)
        return False


async def cache_delete(key: str) -> bool:
    try:
        client = get_redis_client()
        result = await client.delete(key)
        return result > 0
    except Exception as e:
        logger.warning("Cache delete failed key=%s: %s", key, e)
        return False


async def cache_delete_pattern(pattern: str) -> int:
    try:
        client = get_redis_client()
        keys = [k async for k in client.scan_iter(match=pattern)]
        if keys:
            return await client.delete(*keys)
        return 0
    except Exception as e:
        logger.warning("Cache delete pattern failed pattern=%s: %s", pattern, e)
        return 0
