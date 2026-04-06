"""Scheduler helpers: Celery inspect + manual triggers."""

from __future__ import annotations

import asyncio
from typing import Any

from src.celery_app import app
from src.core.config import settings
from src.core.logging import get_logger
from src.ingestion.service import ENDPOINT_REGISTRY, TRIGGERABLE_JOBS
from src.ingestion.tasks import backfill_ingestion, ingest_betlist, ingest_endpoint

logger = get_logger(__name__)


def get_scheduler_status() -> dict[str, Any]:
    try:
        inspect = app.control.inspect()
        active = inspect.active() or {}
        stats = inspect.stats() or {}
        worker_count = len(stats)
    except Exception as e:
        logger.debug("Celery inspect unavailable", error=str(e))
        active = {}
        worker_count = 0

    beat_schedule = getattr(app.conf, "beat_schedule", None) or {}
    jobs = [
        {
            "id": name,
            "name": name,
            "trigger": str(entry.get("schedule")),
        }
        for name, entry in beat_schedule.items()
    ]

    return {
        "running": True,
        "total_jobs": len(jobs),
        "jobs": jobs,
        "ingestion_enabled": settings.ingestion_enabled,
        "interval_seconds": settings.ingestion_interval_seconds,
        "bet_logs_interval_seconds": settings.ingestion_bet_logs_interval_seconds,
        "celery_workers": worker_count,
        "celery_active_tasks": sum(len(tasks) for tasks in active.values()),
        "triggerable_endpoints": TRIGGERABLE_JOBS,
    }


def _run_task_and_wait(task, *args, timeout_seconds: int = 3600) -> dict[str, Any]:
    result = task.delay(*args)
    return result.get(timeout=timeout_seconds)


async def trigger_ingestion_jobs(
    job_names: list[str],
    *,
    timeout_seconds: int = 3600,
) -> dict[str, Any]:
    if not job_names:
        job_names = ["betlist"]
    invalid = [j for j in job_names if j not in TRIGGERABLE_JOBS]
    if invalid:
        raise ValueError(f"Invalid job name(s): {invalid}. Valid: {TRIGGERABLE_JOBS}")

    loop = asyncio.get_event_loop()
    results: dict[str, dict[str, Any]] = {}
    errors: list[str] = []

    for job in job_names:
        try:
            if job == "betlist":
                out = await loop.run_in_executor(
                    None,
                    lambda: _run_task_and_wait(ingest_betlist, timeout_seconds=timeout_seconds),
                )
            else:
                out = await loop.run_in_executor(
                    None,
                    lambda j=job: _run_task_and_wait(
                        ingest_endpoint,
                        j,
                        timeout_seconds=timeout_seconds,
                    ),
                )
            results[job] = out
        except Exception as e:
            logger.warning("Ingestion job failed", job=job, error=str(e))
            results[job] = {"status": "failed", "error": str(e)}
            errors.append(f"{job}: {e}")

    return {
        "jobs": results,
        "triggered": job_names,
        "failed": errors if errors else None,
    }
