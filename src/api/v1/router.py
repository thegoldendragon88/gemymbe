"""API v1 route aggregator."""

from fastapi import APIRouter

from src.api.v1.routes.analytics import router as analytics_router
from src.api.v1.routes.fraud import router as fraud_router
from src.api.v1.routes.game_exceptions import router as game_exceptions_router
from src.api.v1.routes.ingestion import router as ingestion_router
from src.api.v1.routes.status import router as status_router

api_router = APIRouter(prefix="/api/v1")
api_router.include_router(analytics_router)
api_router.include_router(status_router)
api_router.include_router(ingestion_router)
api_router.include_router(fraud_router)
api_router.include_router(
    game_exceptions_router,
    prefix="/fraud/game-exceptions",
)

__all__ = ["api_router"]
