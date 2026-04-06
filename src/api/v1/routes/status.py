"""Placeholder v1 route to verify routing."""

from fastapi import APIRouter

router = APIRouter(tags=["Status"])


@router.get("/status")
async def api_status() -> dict[str, str]:
    return {"service": "golden-empire-yume-api", "api_version": "v1"}
