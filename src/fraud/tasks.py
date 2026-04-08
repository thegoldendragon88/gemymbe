"""Celery tasks for periodic fraud detection and re-classification."""

import asyncio
from datetime import datetime
from typing import Any

from src.core.config import settings
from src.core.logging import get_logger
from src.db.redis.client import init_redis
from src.fraud.service import get_fraud_service

logger = get_logger(__name__)

from src.celery_app import app  # noqa: E402


def _run_async(coro):
    return asyncio.run(coro)


@app.task(name="src.fraud.tasks.detect_fraud", bind=True)
def detect_fraud(self: Any) -> dict[str, Any]:
    logger.info("Celery task: starting fraud detection")

    async def _do() -> dict[str, Any]:
        await init_redis()
        service = get_fraud_service()
        if not settings.fraud_detection_enabled:
            logger.warning("Fraud detection is disabled, skipping scheduled job")
            return {"status": "skipped", "reason": "fraud_detection_disabled"}
        result = await service.detect_fraud(use_fresh_session=True)
        logger.info(
            "Fraud detection completed total=%d inserted=%d skipped=%d failed=%d",
            result.total, result.inserted, result.skipped, result.failed,
        )
        return result.to_dict()

    try:
        return _run_async(_do())
    except Exception as e:
        logger.error("Fraud detection failed: %s", e)
        raise


@app.task(name="src.fraud.tasks.reclassify_detected_players", bind=True)
def reclassify_detected_players(self: Any) -> dict[str, Any]:
    logger.info("Celery task: re-classifying detected players")

    async def _do() -> dict[str, Any]:
        await init_redis()
        service = get_fraud_service()
        return await service.classify_all_players()

    try:
        result = _run_async(_do())
        logger.info(
            "Re-classification completed total=%d classified=%d failed=%d",
            result.get("total", 0), result.get("classified", 0), result.get("failed", 0),
        )
        return result
    except Exception as e:
        logger.error("Re-classification failed: %s", e)
        raise


@app.task(name="src.fraud.tasks.scan_all_fraud", bind=True)
def scan_all_fraud(
    self: Any,
    start_date: str | None = None,
    end_date: str | None = None,
    chunk_hours: float = 2.0,
) -> dict[str, Any]:
    """Full historical scan dispatched via the POST /api/v1/fraud/scan endpoint."""
    logger.info(
        "Celery task: starting full fraud scan start=%s end=%s chunk_hours=%s",
        start_date, end_date, chunk_hours,
    )

    async def _do() -> dict[str, Any]:
        await init_redis()
        service = get_fraud_service()

        parsed_start = datetime.fromisoformat(start_date) if start_date else None
        parsed_end = datetime.fromisoformat(end_date) if end_date else None

        result = await service.scan_all(
            start_date=parsed_start,
            end_date=parsed_end,
            chunk_hours=chunk_hours,
            use_fresh_session=True,
        )
        logger.info(
            "Fraud scan completed total=%d inserted=%d skipped=%d failed=%d",
            result.total, result.inserted, result.skipped, result.failed,
        )
        return result.to_dict()

    try:
        return _run_async(_do())
    except Exception as e:
        logger.error("Fraud scan task failed: %s", e)
        raise
