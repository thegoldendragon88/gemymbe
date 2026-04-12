"""FastAPI application entrypoint — PostgreSQL + optional ingestion API."""

from contextlib import asynccontextmanager

from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware

from src.api.v1.router import api_router
from src.core.config import settings
from src.core.logging import get_logger, setup_logging
from src.db.postgres.session import close_db, init_db
from src.db.redis.client import close_redis, init_redis

setup_logging()
logger = get_logger(__name__)


@asynccontextmanager
async def lifespan(_app: FastAPI):
    logger.info(
        "Starting %s (env=%s)",
        settings.app_name,
        settings.app_env,
    )
    try:
        await init_db()
        try:
            await init_redis()
        except Exception:
            logger.warning("Redis unavailable; analytics caching disabled until Redis is up")
    except Exception:
        logger.exception("Failed to initialize application")
        raise
    yield
    logger.info("Shutting down %s", settings.app_name)
    try:
        await close_redis()
    except Exception:
        pass
    await close_db()


app = FastAPI(
    title="golden-empire-yume-api",
    description="Yume API — FastAPI + PostgreSQL",
    version="0.1.0",
    docs_url="/docs",
    redoc_url="/redoc",
    lifespan=lifespan,
)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

app.include_router(api_router)


@app.get("/health", tags=["Health"])
async def health_check():
    from src.db.postgres.connection import check_connection

    pg_ok = await check_connection()
    overall = "healthy" if pg_ok else "degraded"
    return {
        "status": overall,
        "service": settings.app_name,
        "version": "0.1.0",
        "environment": settings.app_env,
        "dependencies": {
            "postgres": "healthy" if pg_ok else "unhealthy",
        },
    }


@app.get("/", tags=["Root"])
async def root():
    return {
        "message": settings.app_name,
        "docs": "/docs",
        "health": "/health",
        "api_v1": "/api/v1/status",
    }
