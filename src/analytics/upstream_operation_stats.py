"""Upstream-backed operation-stats simulation for analytics endpoints."""

from __future__ import annotations

import asyncio
from dataclasses import dataclass
from decimal import Decimal
from typing import Any

import httpx

from src.core.config import settings
from src.core.logging import get_logger

logger = get_logger(__name__)


@dataclass(slots=True)
class OperationStatsDailySnapshot:
    """Normalized daily snapshot used as operation_stats substitute."""

    day: str
    register: int = 0
    active: int = 0
    online: int = 0
    deposit: Decimal = Decimal("0")
    withdraw: Decimal = Decimal("0")
    bonus: Decimal = Decimal("0")
    turnover: Decimal = Decimal("0")
    winloss: Decimal = Decimal("0")
    ngr: Decimal = Decimal("0")
    bet_count: int = 0
    payout: Decimal = Decimal("0")
    deposit_count: int = 0
    withdrawal_count: int = 0
    bonus_count: int = 0
    deposit_players: int = 0
    withdrawal_players: int = 0
    first_deposit_users: int = 0
    repeat_deposit_users: int = 0
    monthly_accum_balance: Decimal = Decimal("0")


def _to_decimal(value: Any, default: str = "0") -> Decimal:
    if value is None:
        return Decimal(default)
    if isinstance(value, Decimal):
        return value
    try:
        return Decimal(str(value))
    except Exception:
        return Decimal(default)


def _to_int(value: Any) -> int:
    try:
        return int(value or 0)
    except Exception:
        return 0


class UpstreamOperationStatsClient:
    """Fetches and normalizes daily-winloss summaries from upstream API."""

    def __init__(self) -> None:
        base_url = getattr(settings, "analytics_upstream_base_url", "")
        self.base_url = str(base_url).rstrip("/")
        self.path = str(
            getattr(
                settings,
                "analytics_upstream_summary_path",
                "/api/v1/daily-winloss/summary",
            )
        )
        self.timeout = float(getattr(settings, "analytics_upstream_timeout_seconds", 30.0))
        self._semaphore = asyncio.Semaphore(8)

    async def _fetch_day(
        self,
        client: httpx.AsyncClient,
        day: str,
        currency: str | None,
    ) -> OperationStatsDailySnapshot:
        params: dict[str, Any] = {
            "start_date": day,
            "end_date": day,
            "latest_only": str(
                getattr(settings, "analytics_upstream_default_latest_only", True)
            ).lower(),
        }
        if currency:
            params["currency"] = currency
        url = f"{self.base_url}{self.path}"

        async with self._semaphore:
            try:
                response = await client.get(url, params=params)
                response.raise_for_status()
                body = response.json() if response.content else {}
            except Exception as exc:
                logger.warning("upstream daily-winloss fetch failed day=%s error=%s", day, exc)
                return OperationStatsDailySnapshot(day=day)

        turnover = _to_decimal(body.get("turnover"))
        winloss = _to_decimal(body.get("winloss"))
        payout = _to_decimal(body.get("bet_return"))
        if payout == 0:
            # Fallback derivation when upstream omits explicit payout.
            payout = turnover - winloss

        ngr = _to_decimal(body.get("ngr"))
        if ngr == 0 and winloss != 0:
            ngr = winloss

        return OperationStatsDailySnapshot(
            day=day,
            register=_to_int(body.get("register")),
            active=_to_int(body.get("active")),
            online=_to_int(body.get("online")),
            deposit=_to_decimal(body.get("deposit")),
            withdraw=_to_decimal(body.get("withdraw")),
            bonus=_to_decimal(body.get("bonus")),
            turnover=turnover,
            winloss=winloss,
            ngr=ngr,
            bet_count=_to_int(body.get("bet_count")),
            payout=payout,
        )

    async def fetch_daily_summaries(
        self,
        days: list[str],
        currency: str | None = None,
    ) -> dict[str, OperationStatsDailySnapshot]:
        if not days:
            return {}
        if not self.base_url:
            logger.warning("analytics upstream base url is empty; using default snapshots")
            return {day: OperationStatsDailySnapshot(day=day) for day in days}

        async with httpx.AsyncClient(timeout=httpx.Timeout(self.timeout)) as client:
            tasks = [self._fetch_day(client, day, currency) for day in days]
            snapshots = await asyncio.gather(*tasks)
        return {s.day: s for s in snapshots}
