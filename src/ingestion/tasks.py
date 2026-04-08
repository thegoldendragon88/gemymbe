"""Celery tasks wrapping async IngestionService."""

from __future__ import annotations

import asyncio
from datetime import datetime, timedelta, timezone
from typing import Any

from src.celery_app import app
from src.core.logging import get_logger
from src.ingestion.service import get_ingestion_service

logger = get_logger(__name__)


def _run_async(coro):
    return asyncio.run(coro)


def _parse_iso_boundary(value: str, *, is_end: bool) -> datetime:
    raw = value.strip()
    if len(raw) == 10:
        dt = datetime.fromisoformat(raw)
        if is_end:
            dt = dt + timedelta(days=1)
    else:
        dt = datetime.fromisoformat(raw.replace("Z", "+00:00"))
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt


@app.task(name="src.ingestion.tasks.ingest_betlist", bind=True)
def ingest_betlist(self: Any) -> dict[str, Any]:
    """High-frequency betlist ingestion (dedicated queue)."""

    async def _do() -> dict[str, Any]:
        service = get_ingestion_service()
        service._use_fresh_session = True
        try:
            result = await service.ingest_endpoint("betlist")
            if "ingestion_disabled" in result.errors:
                return {"status": "skipped", "reason": "ingestion_disabled"}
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
            result = await service.ingest_endpoint(endpoint_name)
            if "ingestion_disabled" in result.errors:
                return {"status": "skipped", "reason": "ingestion_disabled"}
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
            start = _parse_iso_boundary(start_iso, is_end=False)
            end = _parse_iso_boundary(end_iso, is_end=True)
            res, meta = await service.backfill_endpoint(endpoint_name, start, end)
            out = res.to_dict()
            out.update(meta)
            return out
        finally:
            service._use_fresh_session = False

    return _run_async(_do())
