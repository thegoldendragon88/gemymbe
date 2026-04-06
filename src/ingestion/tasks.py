"""Celery tasks wrapping async IngestionService."""

from __future__ import annotations

import asyncio
from datetime import datetime, timezone
from typing import Any

from src.celery_app import app
from src.core.config import settings
from src.core.logging import get_logger
from src.ingestion.service import get_ingestion_service

logger = get_logger(__name__)


def _run_async(coro):
    return asyncio.run(coro)


@app.task(name="src.ingestion.tasks.ingest_betlist", bind=True)
def ingest_betlist(self: Any) -> dict[str, Any]:
    """High-frequency betlist ingestion (dedicated queue)."""

    async def _do() -> dict[str, Any]:
        service = get_ingestion_service()
        service._use_fresh_session = True
        try:
            if not settings.ingestion_enabled:
                return {"status": "skipped", "reason": "ingestion_disabled"}
            result = await service.ingest_endpoint("betlist")
            return result.to_dict()
        finally:
            service._use_fresh_session = False

    return _run_async(_do())


@app.task(name="src.ingestion.tasks.ingest_endpoint", bind=True)
def ingest_endpoint(self: Any, endpoint_name: str) -> dict[str, Any]:
    async def _do() -> dict[str, Any]:
        service = get_ingestion_service()
        service._use_fresh_session = True
        try:
            if not settings.ingestion_enabled:
                return {"status": "skipped", "reason": "ingestion_disabled"}
            result = await service.ingest_endpoint(endpoint_name)
            return result.to_dict()
        finally:
            service._use_fresh_session = False

    return _run_async(_do())


@app.task(name="src.ingestion.tasks.backfill_ingestion", bind=True)
def backfill_ingestion(
    self: Any,
    endpoint_name: str,
    start_iso: str,
    end_iso: str,
) -> dict[str, Any]:
    async def _do() -> dict[str, Any]:
        service = get_ingestion_service()
        service._use_fresh_session = True
        try:
            start = datetime.fromisoformat(start_iso.replace("Z", "+00:00"))
            end = datetime.fromisoformat(end_iso.replace("Z", "+00:00"))
            if start.tzinfo is None:
                start = start.replace(tzinfo=timezone.utc)
            if end.tzinfo is None:
                end = end.replace(tzinfo=timezone.utc)
            res, meta = await service.backfill_endpoint(endpoint_name, start, end)
            out = res.to_dict()
            out.update(meta)
            return out
        finally:
            service._use_fresh_session = False

    return _run_async(_do())
