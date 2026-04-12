"""Fraud detection scheduling status and manual trigger via Celery."""

from typing import Any

from src.celery_app import app
from src.core.config import settings
from src.core.logging import get_logger
from src.fraud.tasks import detect_fraud

logger = get_logger(__name__)


def get_fraud_scheduler_status() -> dict[str, Any]:
    try:
        inspect = app.control.inspect()
        active = inspect.active() or {}
        stats = inspect.stats() or {}
        worker_count = len(stats)
    except Exception as e:
        logger.debug("Celery inspect unavailable: %s", e)
        active = {}
        worker_count = 0

    beat_schedule = getattr(app.conf, "beat_schedule", None) or {}
    fraud_jobs = [
        {"id": name, "name": name, "trigger": str(entry.get("schedule", "?"))}
        for name, entry in beat_schedule.items()
        if "fraud" in name
    ]

    return {
        "running": True,
        "jobs": fraud_jobs,
        "fraud_detection_enabled": settings.fraud_detection_enabled,
        "interval_seconds": settings.fraud_detection_interval,
        "lookback_minutes": settings.fraud_detection_lookback_minutes,
        "initial_lookback_minutes": settings.fraud_detection_initial_lookback_minutes,
        "celery_workers": worker_count,
        "celery_active_tasks": sum(len(tasks) for tasks in active.values()),
    }


async def trigger_fraud_detection_now() -> dict[str, Any]:
    import asyncio

    logger.info("Manual fraud detection trigger")
    result = detect_fraud.delay()

    def _get() -> dict[str, Any]:
        return result.get(timeout=300)

    loop = asyncio.get_event_loop()
    return await loop.run_in_executor(None, _get)
