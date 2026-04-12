"""Celery application: RabbitMQ broker, Redis result backend (BE parity)."""

import asyncio

from celery import Celery
from celery.schedules import crontab
from celery.signals import worker_process_init

from src.core.config import get_settings
from src.core.logging import get_logger
from src.db.postgres.session import init_db

logger = get_logger(__name__)
settings = get_settings()

app = Celery(
    "yume_api",
    broker=settings.celery_broker_url,
    backend=settings.celery_result_backend_resolved,
)

app.conf.update(
    timezone="UTC",
    enable_utc=True,
    task_serializer="json",
    accept_content=["json"],
    result_serializer="json",
    task_track_started=True,
    task_time_limit=600,
    task_soft_time_limit=540,
    worker_prefetch_multiplier=1,
    task_annotations={
        "src.ingestion.tasks.backfill_ingestion": {
            "time_limit": 7200,
            "soft_time_limit": 7140,
        },
        "src.fraud.tasks.scan_all_fraud": {
            "time_limit": 7200,
            "soft_time_limit": 7140,
        },
    },
    task_routes={
        "src.ingestion.tasks.ingest_betlist": {"queue": "bet_logs"},
        "src.ingestion.tasks.backfill_ingestion": {"queue": "ingestion"},
        "src.ingestion.tasks.*": {"queue": "ingestion"},
        "src.fraud.tasks.*": {"queue": "fraud"},
        "src.analytics.tasks.*": {"queue": "ingestion"},
    },
    task_default_queue="default",
    beat_schedule={
        "ingest-betlist": {
            "task": "src.ingestion.tasks.ingest_betlist",
            "schedule": float(settings.ingestion_bet_logs_interval_seconds),
            "options": {"queue": "bet_logs"},
        },
        "ingest-deposits": {
            "task": "src.ingestion.tasks.ingest_endpoint",
            "schedule": float(settings.ingestion_interval_seconds),
            "args": ("deposits",),
            "options": {"queue": "ingestion"},
        },
        "ingest-withdrawals": {
            "task": "src.ingestion.tasks.ingest_endpoint",
            "schedule": float(settings.ingestion_interval_seconds),
            "args": ("withdrawals",),
            "options": {"queue": "ingestion"},
        },
        "ingest-bonus-orders": {
            "task": "src.ingestion.tasks.ingest_endpoint",
            "schedule": float(settings.ingestion_interval_seconds),
            "args": ("bonus_orders",),
            "options": {"queue": "ingestion"},
        },
        "ingest-bonus-catalog": {
            "task": "src.ingestion.tasks.ingest_endpoint",
            "schedule": float(settings.ingestion_interval_seconds) * 6,
            "args": ("bonus_catalog",),
            "options": {"queue": "ingestion"},
        },
        "ingest-ip-logs": {
            "task": "src.ingestion.tasks.ingest_endpoint",
            "schedule": float(settings.ingestion_interval_seconds),
            "args": ("ip_logs",),
            "options": {"queue": "ingestion"},
        },
        "ingest-last-login": {
            "task": "src.ingestion.tasks.ingest_endpoint",
            "schedule": float(settings.ingestion_interval_seconds),
            "args": ("last_login_players",),
            "options": {"queue": "ingestion"},
        },
        "ingest-member-bank-cards": {
            "task": "src.ingestion.tasks.ingest_endpoint",
            "schedule": float(settings.ingestion_interval_seconds),
            "args": ("member_bank_cards",),
            "options": {"queue": "ingestion"},
        },
        "ingest-member-summaries": {
            "task": "src.ingestion.tasks.ingest_endpoint",
            "schedule": float(settings.ingestion_interval_seconds),
            "args": ("member_summaries",),
            "options": {"queue": "ingestion"},
        },
        "ingest-members-data": {
            "task": "src.ingestion.tasks.ingest_endpoint",
            "schedule": float(settings.ingestion_interval_seconds) * 2,
            "args": ("members_data",),
            "options": {"queue": "ingestion"},
        },
        "ingest-active-players": {
            "task": "src.ingestion.tasks.ingest_endpoint",
            "schedule": float(settings.ingestion_interval_seconds) * 2,
            "args": ("active_players",),
            "options": {"queue": "ingestion"},
        },
        "fraud-detection": {
            "task": "src.fraud.tasks.detect_fraud",
            "schedule": float(settings.fraud_detection_interval),
            "options": {"queue": "fraud"},
        },
        "compute-metrics-hourly": {
            "task": "src.analytics.tasks.compute_metrics_hourly",
            "schedule": 300.0,
            "options": {"queue": "ingestion"},
        },
        "compute-bet-log-5min-rollup": {
            "task": "src.analytics.tasks.compute_bet_log_5min_rollup",
            "schedule": crontab(minute="*/5"),
            "options": {"queue": "ingestion", "priority": 8},
        },
        "compute-top-snapshots": {
            "task": "src.analytics.tasks.compute_top_snapshots",
            "schedule": 90.0,
            "options": {"queue": "ingestion"},
        },
        "compute-market-saturation-daily": {
            "task": "src.analytics.tasks.compute_market_saturation_daily",
            "schedule": crontab(hour=0, minute=10),
            "options": {"queue": "ingestion"},
        },
    },
)


# Register task modules after `app` exists (avoids circular import).
import src.ingestion.tasks  # noqa: E402, F401
import src.analytics.tasks  # noqa: E402, F401
import src.fraud.tasks  # noqa: E402, F401


@worker_process_init.connect
def _init_worker_process(**kwargs: object) -> None:
    try:
        loop = asyncio.new_event_loop()
        asyncio.set_event_loop(loop)
        loop.run_until_complete(init_db())
        loop.close()
        logger.info("Celery worker: DB connection verified")
    except Exception as e:
        logger.error("Celery worker init failed", error=str(e))
        raise
