"""Async Redis client management."""

import redis.asyncio as redis
from redis.asyncio import Redis

from src.core.config import settings
from src.core.exceptions import CacheConnectionException
from src.core.logging import get_logger

logger = get_logger(__name__)

_redis_client: Redis | None = None


def create_redis_client() -> Redis:
    return redis.from_url(
        settings.redis_url,
        encoding="utf-8",
        decode_responses=True,
        socket_connect_timeout=5,
        socket_timeout=5,
        retry_on_timeout=True,
    )


async def init_redis() -> Redis:
    global _redis_client
    try:
        _redis_client = create_redis_client()
        await _redis_client.ping()
        logger.info("Redis connection established")
        return _redis_client
    except Exception as e:
        logger.error("Redis connection failed: %s", e)
        raise CacheConnectionException(
            message=f"Failed to connect to Redis: {e}",
            code="REDIS_CONNECTION_FAILED",
        )


async def close_redis() -> None:
    global _redis_client
    if _redis_client:
        await _redis_client.close()
        _redis_client = None
        logger.info("Redis connection closed")


def get_redis_client() -> Redis:
    if _redis_client is None:
        raise CacheConnectionException(
            message="Redis client not initialized. Call init_redis() first.",
            code="REDIS_NOT_INITIALIZED",
        )
    return _redis_client
