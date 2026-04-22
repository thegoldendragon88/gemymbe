"""Application settings (pydantic-settings)."""

from functools import lru_cache
from typing import Literal
from urllib.parse import urlparse, urlunparse

from pydantic import Field, field_validator
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        case_sensitive=False,
        extra="ignore",
    )

    app_name: str = Field(default="golden-empire-yume-api")
    app_env: Literal["development", "staging", "production"] = Field(
        default="development",
    )
    debug: bool = Field(default=False)
    log_level: Literal[
        "DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL"
    ] = Field(default="INFO")

    api_port: int = Field(default=8000)
    api_host: str = Field(default="0.0.0.0")

    database_url: str = Field(
        default=(
            "postgresql+asyncpg://yume:yume_dev_password@"
            "localhost:5432/yume"
        ),
        description="Async SQLAlchemy URL (asyncpg)",
    )

    db_pool_size: int = Field(default=5)
    db_max_overflow: int = Field(default=10)
    db_pool_timeout: int = Field(default=30)
    db_pool_recycle: int = Field(default=1800)

    # Triton crawler (upstream)
    triton_base_url: str = Field(default="", description="Triton API base, no trailing slash")
    triton_bearer_token: str = Field(default="")
    triton_timeout_seconds: float = Field(default=60.0)
    triton_max_retries: int = Field(default=3)

    # Analytics upstream (operation_stats simulation source)
    analytics_upstream_base_url: str = Field(
        default="http://172.237.89.143:5000",
        description="Upstream analytics host used to simulate operation_stats",
    )
    analytics_upstream_summary_path: str = Field(
        default="/api/v1/daily-winloss/summary",
        description="Path for upstream daily-winloss summary endpoint",
    )
    analytics_upstream_timeout_seconds: float = Field(default=30.0)
    analytics_upstream_default_latest_only: bool = Field(default=True)

    # Outbound HTTP proxy (same pattern as golden-empire-be; for IP-whitelisted Triton)
    proxy_enabled: bool = Field(default=False)
    proxy_url: str = Field(default="")
    proxy_username: str = Field(default="")
    proxy_password: str = Field(default="")

    ingestion_timezone: str = Field(
        default="Asia/Manila",
        description="IANA zone for naive API datetimes",
    )
    ingestion_enabled: bool = Field(default=True)
    ingestion_batch_size: int = Field(default=500)
    ingestion_interval_seconds: float = Field(default=60.0)
    ingestion_bet_logs_interval_seconds: float = Field(default=30.0)
    ingestion_request_delay_seconds: float = Field(default=0.25)
    ingestion_default_limit: int = Field(default=1000)
    ingestion_default_betlist_lookback_minutes: int = Field(default=15)

    # DuckDB (fraud analytics)
    duckdb_threads: int = Field(default=4)
    duckdb_memory_limit: str = Field(default="2GB")

    # Fraud detection
    fraud_detection_enabled: bool = Field(default=True)
    fraud_detection_interval: int = Field(default=60, description="Seconds between scheduled runs")
    fraud_detection_lookback_minutes: int = Field(default=1)
    fraud_detection_initial_lookback_minutes: int = Field(
        default=1440,
        description=(
            "When Redis has no fraud:last_successful_run, scan this many minutes "
            "back (not just lookback_minutes) so existing bet_logs are not skipped "
            "after deploy"
        ),
    )
    fraud_detection_batch_size: int = Field(default=10000)
    fraud_alert_threshold: float = Field(default=0.8)
    fraud_high_risk_threshold: float = Field(default=0.95)

    # OpenAI (fraud description generation — optional)
    openai_api_key: str = Field(default="", description="OpenAI API key")
    openai_model: str = Field(default="gpt-4o-mini")
    openai_timeout: int = Field(default=30)
    fraud_description_cache_ttl: int = Field(default=86400, description="Redis TTL for cached fraud descriptions (s)")

    # Cache TTL
    cache_ttl_short: int = Field(default=30)
    cache_ttl_medium: int = Field(default=300)
    cache_ttl_long: int = Field(default=3600)
    metrics_history_cache_ttl: int = Field(
        default=3600,
        description="Redis TTL for metrics-history / radar-chart (rolling ranges)",
    )
    metrics_history_cache_ttl_static: int = Field(
        default=86400,
        description="Redis TTL for static ranges (yesterday, last_week, last_month)",
    )

    # Bridge API (clients calling yume)
    yume_api_keys: str = Field(
        default="",
        description="Comma-separated API keys for X-API-Key auth",
    )

    # Celery / Redis / RabbitMQ
    celery_broker_url: str = Field(
        default="amqp://guest:guest@localhost:5672//",
    )
    celery_result_backend: str | None = Field(default=None)
    redis_url: str = Field(default="redis://localhost:6379/0")

    @property
    def is_development(self) -> bool:
        return self.app_env == "development"

    @property
    def sync_database_url(self) -> str:
        url: str = str(self.database_url)
        return url.replace("+asyncpg", "+psycopg2")

    @property
    def celery_result_backend_resolved(self) -> str:
        return self.celery_result_backend or self.redis_url

    @property
    def yume_api_key_list(self) -> list[str]:
        if not self.yume_api_keys.strip():
            return []
        return [k.strip() for k in self.yume_api_keys.split(",") if k.strip()]

    @property
    def proxy_auth_url(self) -> str | None:
        """Proxy URL with optional username/password (for httpx)."""
        if not self.proxy_enabled or not self.proxy_url:
            return None
        if self.proxy_username and self.proxy_password:
            parsed = urlparse(self.proxy_url)
            netloc = f"{self.proxy_username}:{self.proxy_password}@{parsed.hostname}"
            if parsed.port:
                netloc += f":{parsed.port}"
            return urlunparse((parsed.scheme, netloc, parsed.path, "", "", ""))
        return self.proxy_url

    @field_validator("triton_base_url")
    @classmethod
    def strip_base_url(cls, v: str) -> str:
        return v.rstrip("/") if v else v


@lru_cache
def get_settings() -> Settings:
    return Settings()


settings = get_settings()
