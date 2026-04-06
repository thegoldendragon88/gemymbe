"""HTTP client for Triton partner crawler API."""

from __future__ import annotations

import asyncio
from datetime import datetime, timedelta, timezone
from typing import Any
from zoneinfo import ZoneInfo

import httpx
from tenacity import (
    retry,
    retry_if_exception_type,
    stop_after_attempt,
    wait_exponential,
)

from src.core.config import Settings, get_settings
from src.core.exceptions import (
    ExternalAPIAuthenticationException,
    ExternalAPIRateLimitException,
    ExternalAPIResponseException,
)
from src.core.logging import get_logger

logger = get_logger(__name__)


class ExternalAPIConnectionException(Exception):
    pass


class ExternalAPITimeoutException(Exception):
    pass


class TritonAPIClient:
    MAX_PAGE_SIZE = 5000

    def __init__(self, settings: Settings | None = None) -> None:
        self._settings = settings or get_settings()
        self.base_url = (self._settings.triton_base_url or "").rstrip("/")
        self.auth_token = self._settings.triton_bearer_token
        self.timeout = self._settings.triton_timeout_seconds
        self._tz = ZoneInfo(self._settings.ingestion_timezone)
        self.proxy_enabled = self._settings.proxy_enabled
        self._proxy_url = self._settings.proxy_auth_url

    def _headers(self) -> dict[str, str]:
        return {
            "Authorization": f"Bearer {self.auth_token}",
            "Accept": "application/json",
            "Content-Type": "application/json",
        }

    def _client(self) -> httpx.AsyncClient:
        # httpx 0.27+ expects a single proxy URL (not per-scheme dict like 0.26).
        proxy = None
        if self.proxy_enabled and self._proxy_url:
            proxy = self._proxy_url
            logger.debug(
                "Using proxy for Triton requests",
                proxy_host=self._settings.proxy_url,
            )
        return httpx.AsyncClient(
            timeout=httpx.Timeout(self.timeout),
            headers=self._headers(),
            follow_redirects=True,
            proxy=proxy,
        )

    @retry(
        retry=retry_if_exception_type(
            (ExternalAPIConnectionException, ExternalAPITimeoutException, ExternalAPIRateLimitException)
        ),
        stop=stop_after_attempt(3),
        wait=wait_exponential(multiplier=1, min=2, max=60),
        reraise=True,
    )
    async def _request(
        self,
        method: str,
        path: str,
        params: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        if not self.base_url:
            raise ValueError("triton_base_url is not configured")
        url = f"{self.base_url}{path}"
        try:
            async with self._client() as client:
                resp = await client.request(method, url, params=params)
        except httpx.ConnectError as e:
            raise ExternalAPIConnectionException(str(e)) from e
        except httpx.TimeoutException as e:
            raise ExternalAPITimeoutException(str(e)) from e

        if resp.status_code == 401:
            raise ExternalAPIAuthenticationException(
                message="Triton authentication failed",
                code="TRITON_AUTH",
                details={"status_code": 401},
            )
        if resp.status_code == 429:
            raise ExternalAPIRateLimitException(
                message="Triton rate limited",
                code="TRITON_429",
                details={"retry_after": resp.headers.get("Retry-After")},
            )
        if resp.status_code >= 400:
            raise ExternalAPIResponseException(
                status_code=resp.status_code,
                response_body=resp.text or "",
            )

        return resp.json()

    def format_query_dt(self, dt: datetime) -> str:
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        local = dt.astimezone(self._tz)
        return local.strftime("%Y-%m-%d %H:%M:%S")

    async def fetch_page(
        self,
        path: str,
        params: dict[str, Any],
    ) -> dict[str, Any]:
        return await self._request("GET", path, params=params)

    async def fetch_all_pages(
        self,
        path: str,
        base_params: dict[str, Any],
        page_size: int | None = None,
        delay_seconds: float = 0.0,
    ) -> list[dict[str, Any]]:
        limit = min(page_size or self._settings.ingestion_default_limit, self.MAX_PAGE_SIZE)
        all_rows: list[dict[str, Any]] = []
        page = 1
        while True:
            if page > 1 and delay_seconds > 0:
                await asyncio.sleep(delay_seconds)
            params = {**base_params, "limit": limit, "page": page}
            body = await self.fetch_page(path, params)
            records = body.get("records") or []
            all_rows.extend(records)
            meta = body.get("metadata") or {}
            total_pages = int(meta.get("total_pages") or 1)
            if page >= total_pages:
                break
            page += 1
        return all_rows

    def rolling_window_params(self, minutes: int = 15) -> dict[str, str]:
        end = datetime.now(timezone.utc)
        start = end - timedelta(minutes=minutes)
        return {
            "start_time": self.format_query_dt(start),
            "end_time": self.format_query_dt(end),
        }
