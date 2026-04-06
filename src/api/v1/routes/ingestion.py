"""Ingestion control plane (API key protected)."""

from typing import Any

from fastapi import APIRouter, Depends, Query
from pydantic import BaseModel, Field

from src.api.deps import verify_api_key
from src.ingestion.scheduler import get_scheduler_status, trigger_ingestion_jobs
from src.ingestion.service import ENDPOINT_REGISTRY, TRIGGERABLE_JOBS

router = APIRouter(prefix="/ingestion", tags=["Ingestion"])


class TriggerIngestionRequest(BaseModel):
    jobs: list[str] = Field(
        default_factory=list,
        description="Registry endpoint names; empty defaults to betlist",
    )
    timeout_seconds: int = Field(default=3600, ge=60, le=14400)


class BackfillRequest(BaseModel):
    endpoint: str
    start_time: str = Field(description="ISO-8601 datetime")
    end_time: str = Field(description="ISO-8601 datetime")


@router.get("/scheduler/status")
async def scheduler_status(
    _api_key: str = Depends(verify_api_key),
) -> dict[str, Any]:
    return get_scheduler_status()


@router.get("/endpoints")
async def list_endpoints(
    _api_key: str = Depends(verify_api_key),
) -> dict[str, Any]:
    detail = {
        k: {"path": v.url_path, "uses_time_range": v.uses_time_range}
        for k, v in ENDPOINT_REGISTRY.items()
    }
    return {"endpoints": TRIGGERABLE_JOBS, "detail": detail}


@router.post("/trigger")
async def trigger_ingestion(
    body: TriggerIngestionRequest,
    _api_key: str = Depends(verify_api_key),
) -> dict[str, Any]:
    jobs = body.jobs or ["betlist"]
    return await trigger_ingestion_jobs(
        jobs,
        timeout_seconds=body.timeout_seconds,
    )


@router.post("/backfill")
async def trigger_backfill(
    body: BackfillRequest,
    _api_key: str = Depends(verify_api_key),
) -> dict[str, Any]:
    if body.endpoint not in ENDPOINT_REGISTRY:
        return {
            "error": f"Unknown endpoint: {body.endpoint}",
            "valid": TRIGGERABLE_JOBS,
        }
    from src.ingestion.tasks import backfill_ingestion

    result = backfill_ingestion.delay(
        body.endpoint,
        body.start_time,
        body.end_time,
    )
    return {
        "task_id": result.id,
        "status": "queued",
        "endpoint": body.endpoint,
    }


@router.post("/trigger/{endpoint_name}")
async def trigger_one(
    endpoint_name: str,
    timeout_seconds: int = Query(default=3600, ge=60, le=14400),
    _api_key: str = Depends(verify_api_key),
) -> dict[str, Any]:
    return await trigger_ingestion_jobs(
        [endpoint_name],
        timeout_seconds=timeout_seconds,
    )
