"""
Analytics API (no operation_stats). Hourly metrics-history / radar: 1hr, 3hr, today only.
"""

import asyncio
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from typing import Annotated, Any, Literal
from zoneinfo import ZoneInfo

from fastapi import APIRouter, Body, Depends, HTTPException, Query, status
from sqlalchemy import and_, case, cast, func, select
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.ext.asyncio import AsyncSession

from src.analytics.manila_calendar import (
    manila_days_in_half_open_utc_range,
)
from src.analytics.upstream_operation_stats import (
    OperationStatsDailySnapshot,
    UpstreamOperationStatsClient,
)
from src.analytics.tasks import (
    compute_bet_log_5min_rollup,
    compute_market_saturation_daily,
    compute_metrics_hourly,
    compute_top_snapshots,
)
from src.api.deps import verify_api_key
from src.core.config import settings
from src.core.logging import get_logger
from src.db.postgres.session import get_async_session
from src.db.redis.cache import cache_delete_pattern, cache_get, cache_set
from src.models.bet_log import BetLog
from src.models.bonus_order import BonusOrder
from src.models.deposit_order import DepositOrder
from src.models.last_active_player import LastActivePlayer
from src.models.market_saturation_daily import MarketSaturationDaily
from src.models.metrics_history_hourly import MetricsHistoryHourly
from src.models.top_games_snapshot import TopGamesSnapshot
from src.models.top_players_snapshot import TopPlayersSnapshot
from src.models.top_providers_snapshot import TopProvidersSnapshot
from src.models.withdraw_order import WithdrawOrder
from src.schemas.analytics import (
    AMOUNT_RANGES,
    AnalyticsBackfillRequest,
    AnalyticsBackfillResponse,
    AmountRangeRow,
    AmountRangeSection,
    AmountRangeTablesResponse,
    ChannelBreakdown,
    ChannelsDepositsResponse,
    DEFAULT_ANALYTICS_TIME_RANGE,
    DepositWithdrawalTimeSeriesPoint,
    DepositWithdrawalTimeSeriesResponse,
    FinancialStatementResponse,
    FinancialStatementSection,
    FunnelResponse,
    FunnelStage,
    KPIMetric,
    KPIsResponse,
    MarketSaturationCity,
    MarketSaturationResponse,
    MetricsHistoryEntry,
    MetricsHistoryMetadata,
    MetricsHistoryResponse,
    ProviderBreakdown,
    RadarChartMetric,
    RadarChartResponse,
    TimeSeriesDataPoint,
    TimeSeriesResponse,
    TopDepositorItem,
    TopDepositorsResponse,
    TopGameItem,
    TopGamesResponse,
    TopPlayerItem,
    TopPlayersResponse,
    TopProcessorItem,
    TopProcessorsResponse,
    TopProviderItem,
    TopProvidersResponse,
    TopWithdrawerItem,
    TopWithdrawersResponse,
)
from src.schemas.detected_bet_log import TimePeriod, TimeRangePreset

_log = get_logger(__name__)

router = APIRouter(prefix="/analytics", tags=["Analytics"])
_upstream_opstats = UpstreamOperationStatsClient()

MANILA_TZ = ZoneInfo("Asia/Manila")

PRESET_TO_PERIOD = {
    TimeRangePreset.HOUR_1: "1h",
    TimeRangePreset.HOUR_3: "3h",
    TimeRangePreset.TODAY: "today",
    TimeRangePreset.YESTERDAY: "yesterday",
    TimeRangePreset.THIS_WEEK: "this_week",
    TimeRangePreset.LAST_WEEK: "last_week",
    TimeRangePreset.THIS_MONTH: "this_month",
    TimeRangePreset.LAST_MONTH: "last_month",
}


def _to_decimal(value: Decimal | int | float | str | None) -> Decimal:
    if value is None:
        return Decimal("0")
    if isinstance(value, Decimal):
        return value
    try:
        return Decimal(str(value))
    except Exception:
        return Decimal("0")


def _to_int(value: int | float | str | None) -> int:
    try:
        return int(value or 0)
    except Exception:
        return 0


def _row_to_kpi_metrics(
    *,
    ggr: Decimal,
    deposit_total: Decimal,
    withdrawal_total: Decimal,
    bonus_total: Decimal,
    active_player_count: int,
    new_player_count: int,
    valid_turnover: Decimal,
    payout_total: Decimal,
    bet_count: int,
    online_player_count: int,
    deposit_count: int = 0,
    withdrawal_count: int = 0,
) -> dict[str, KPIMetric]:
    return {
        "gross_gaming_revenue": KPIMetric(value=float(ggr), label="GGR", format="currency"),
        "total_deposit": KPIMetric(
            value=float(deposit_total),
            label="Total Deposit",
            format="currency",
        ),
        "total_withdrawal": KPIMetric(
            value=float(withdrawal_total),
            label="Total Withdrawal",
            format="currency",
        ),
        "total_bonus": KPIMetric(value=float(bonus_total), label="Total Bonus", format="currency"),
        "active_players": KPIMetric(value=active_player_count, label="Active Players", format="number"),
        "new_players": KPIMetric(value=new_player_count, label="New Players", format="number"),
        "valid_turnover": KPIMetric(
            value=float(valid_turnover),
            label="Valid Turnover",
            format="currency",
        ),
        "total_payout_amount": KPIMetric(
            value=float(payout_total),
            label="Total Payout Amount",
            format="currency",
        ),
        "betting_transaction_count": KPIMetric(
            value=bet_count,
            label="Betting Transaction Count",
            format="number",
        ),
        "online_players": KPIMetric(value=online_player_count, label="Online Players", format="number"),
        "deposit_count": KPIMetric(value=deposit_count, label="Deposit Count", format="number"),
        "withdrawal_count": KPIMetric(
            value=withdrawal_count,
            label="Withdrawal Count",
            format="number",
        ),
    }


async def _fetch_raw_daily_maps(
    session: AsyncSession,
    start_utc: datetime,
    end_utc: datetime,
) -> dict[str, dict[str, Decimal | int]]:
    days = manila_days_in_half_open_utc_range(start_utc, end_utc)
    if not days:
        return {}

    dep_stmt = (
        select(
            func.date(DepositOrder.source_created_at).label("day"),
            func.coalesce(func.sum(DepositOrder.amount), 0).label("deposit_amount"),
            func.count().label("deposit_count"),
            func.count(func.distinct(DepositOrder.player_account)).label("deposit_players"),
        )
        .where(
            DepositOrder.source_created_at >= start_utc,
            DepositOrder.source_created_at < end_utc,
            DepositOrder.source_created_at.isnot(None),
            DepositOrder.order_stats == "success",
        )
        .group_by(func.date(DepositOrder.source_created_at))
    )
    wd_stmt = (
        select(
            func.date(WithdrawOrder.source_created_at).label("day"),
            func.coalesce(func.sum(WithdrawOrder.amount), 0).label("withdrawal_amount"),
            func.count().label("withdrawal_count"),
            func.count(func.distinct(WithdrawOrder.player_account)).label("withdrawal_players"),
        )
        .where(
            WithdrawOrder.source_created_at >= start_utc,
            WithdrawOrder.source_created_at < end_utc,
            WithdrawOrder.source_created_at.isnot(None),
            WithdrawOrder.order_stats == "success",
        )
        .group_by(func.date(WithdrawOrder.source_created_at))
    )
    bonus_stmt = (
        select(
            func.date(BonusOrder.source_created_at).label("day"),
            func.coalesce(func.sum(BonusOrder.amount), 0).label("bonus_amount"),
            func.count().label("bonus_count"),
        )
        .where(
            BonusOrder.source_created_at >= start_utc,
            BonusOrder.source_created_at < end_utc,
            BonusOrder.source_created_at.isnot(None),
            BonusOrder.order_stats == "success",
        )
        .group_by(func.date(BonusOrder.source_created_at))
    )
    bet_stmt = (
        select(
            func.date(BetLog.confirmed_at).label("day"),
            func.coalesce(func.sum(BetLog.stake_amount), 0).label("turnover"),
            func.coalesce(func.sum(BetLog.payout_amount), 0).label("payout"),
            func.count().label("bet_count"),
            func.count(func.distinct(BetLog.player_account)).label("active_players"),
        )
        .where(
            BetLog.confirmed_at >= start_utc,
            BetLog.confirmed_at < end_utc,
        )
        .group_by(func.date(BetLog.confirmed_at))
    )
    repeat_dep_stmt = (
        select(
            func.date(DepositOrder.source_created_at).label("day"),
            DepositOrder.player_account.label("player_account"),
            func.count().label("daily_deposit_count"),
        )
        .where(
            DepositOrder.source_created_at >= start_utc,
            DepositOrder.source_created_at < end_utc,
            DepositOrder.source_created_at.isnot(None),
            DepositOrder.order_stats == "success",
        )
        .group_by(func.date(DepositOrder.source_created_at), DepositOrder.player_account)
        .having(func.count() >= 2)
    )
    active_stmt = (
        select(
            func.date(LastActivePlayer.last_active_at).label("day"),
            func.count(func.distinct(LastActivePlayer.player_id)).label("online_count"),
        )
        .where(
            LastActivePlayer.last_active_at >= start_utc,
            LastActivePlayer.last_active_at < end_utc,
        )
        .group_by(func.date(LastActivePlayer.last_active_at))
    )

    dep_rows = (await session.execute(dep_stmt)).all()
    wd_rows = (await session.execute(wd_stmt)).all()
    bonus_rows = (await session.execute(bonus_stmt)).all()
    bet_rows = (await session.execute(bet_stmt)).all()
    repeat_rows = (await session.execute(repeat_dep_stmt)).all()
    active_rows = (await session.execute(active_stmt)).all()

    by_day: dict[str, dict[str, Decimal | int]] = {day: {} for day in days}
    for row in dep_rows:
        day = row.day.strftime("%Y-%m-%d")
        by_day.setdefault(day, {})
        by_day[day]["deposit_amount"] = _to_decimal(row.deposit_amount)
        by_day[day]["deposit_count"] = _to_int(row.deposit_count)
        by_day[day]["deposit_players"] = _to_int(row.deposit_players)
        by_day[day]["first_deposit_users"] = _to_int(row.deposit_players)
    for row in wd_rows:
        day = row.day.strftime("%Y-%m-%d")
        by_day.setdefault(day, {})
        by_day[day]["withdrawal_amount"] = _to_decimal(row.withdrawal_amount)
        by_day[day]["withdrawal_count"] = _to_int(row.withdrawal_count)
        by_day[day]["withdrawal_players"] = _to_int(row.withdrawal_players)
    for row in bonus_rows:
        day = row.day.strftime("%Y-%m-%d")
        by_day.setdefault(day, {})
        by_day[day]["bonus_amount"] = _to_decimal(row.bonus_amount)
        by_day[day]["bonus_count"] = _to_int(row.bonus_count)
    for row in bet_rows:
        day = row.day.strftime("%Y-%m-%d")
        by_day.setdefault(day, {})
        by_day[day]["turnover"] = _to_decimal(row.turnover)
        by_day[day]["payout"] = _to_decimal(row.payout)
        by_day[day]["bet_count"] = _to_int(row.bet_count)
        by_day[day]["active_players"] = _to_int(row.active_players)
    repeat_users: dict[str, int] = {}
    for row in repeat_rows:
        day = row.day.strftime("%Y-%m-%d")
        repeat_users[day] = repeat_users.get(day, 0) + 1
    for day, repeat_count in repeat_users.items():
        by_day.setdefault(day, {})
        by_day[day]["repeat_deposit_users"] = repeat_count
    for row in active_rows:
        day = row.day.strftime("%Y-%m-%d")
        by_day.setdefault(day, {})
        by_day[day]["online_count"] = _to_int(row.online_count)
    return by_day


async def _fetch_operation_stats_daily(
    session: AsyncSession,
    start_utc: datetime,
    end_utc: datetime,
    currency: str | None = None,
) -> list[OperationStatsDailySnapshot]:
    days = manila_days_in_half_open_utc_range(start_utc, end_utc)
    if not days:
        return []

    upstream_rows = await _upstream_opstats.fetch_daily_summaries(days, currency=currency)
    raw_by_day = await _fetch_raw_daily_maps(session, start_utc, end_utc)
    merged: list[OperationStatsDailySnapshot] = []
    running_monthly: dict[str, Decimal] = {}

    for day in days:
        item = upstream_rows.get(day) or OperationStatsDailySnapshot(day=day)
        raw = raw_by_day.get(day, {})

        item.deposit = item.deposit or _to_decimal(raw.get("deposit_amount"))
        item.withdraw = item.withdraw or _to_decimal(raw.get("withdrawal_amount"))
        item.bonus = item.bonus or _to_decimal(raw.get("bonus_amount"))
        item.bet_count = item.bet_count or _to_int(raw.get("bet_count"))
        item.turnover = item.turnover or _to_decimal(raw.get("turnover"))
        item.payout = item.payout or _to_decimal(raw.get("payout"))
        item.deposit_count = item.deposit_count or _to_int(raw.get("deposit_count"))
        item.withdrawal_count = item.withdrawal_count or _to_int(raw.get("withdrawal_count"))
        item.bonus_count = item.bonus_count or _to_int(raw.get("bonus_count"))
        item.deposit_players = item.deposit_players or _to_int(raw.get("deposit_players"))
        item.withdrawal_players = item.withdrawal_players or _to_int(raw.get("withdrawal_players"))
        item.first_deposit_users = item.first_deposit_users or _to_int(raw.get("first_deposit_users"))
        item.repeat_deposit_users = item.repeat_deposit_users or _to_int(raw.get("repeat_deposit_users"))
        item.active = item.active or _to_int(raw.get("active_players"))
        item.online = item.online or _to_int(raw.get("online_count"))
        if item.payout == 0 and item.turnover != 0:
            item.payout = item.turnover - item.winloss
        if item.ngr == 0 and item.winloss != 0:
            item.ngr = item.winloss

        month_key = day[:7]
        running_monthly[month_key] = running_monthly.get(month_key, Decimal("0")) + item.winloss
        item.monthly_accum_balance = running_monthly[month_key]
        merged.append(item)
    return merged


def _resolve_time_range(
    time_range: TimeRangePreset,
    date_from: datetime | None,
    date_to: datetime | None,
) -> tuple[datetime, datetime]:
    now = datetime.now(MANILA_TZ)
    today_start = now.replace(hour=0, minute=0, second=0, microsecond=0)

    if time_range == TimeRangePreset.CUSTOM:
        if not date_from or not date_to:
            raise HTTPException(
                status_code=status.HTTP_400_BAD_REQUEST,
                detail="date_from and date_to required for time_range=custom",
            )
        if date_from > date_to:
            raise HTTPException(
                status_code=status.HTTP_400_BAD_REQUEST,
                detail="date_from must be before date_to",
            )
        start = date_from.replace(tzinfo=timezone.utc) if date_from.tzinfo is None else date_from
        end = date_to.replace(tzinfo=timezone.utc) if date_to.tzinfo is None else date_to
        return start, end

    match time_range:
        case TimeRangePreset.HOUR_1:
            start = now - timedelta(hours=1)
            end = now
        case TimeRangePreset.HOUR_3:
            start = now - timedelta(hours=3)
            end = now
        case TimeRangePreset.TODAY:
            start = today_start
            end = now
        case TimeRangePreset.YESTERDAY:
            yesterday_start = today_start - timedelta(days=1)
            end = today_start
            start = yesterday_start
        case TimeRangePreset.THIS_WEEK:
            week_start = today_start - timedelta(days=now.weekday())
            start = week_start
            end = now
        case TimeRangePreset.LAST_WEEK:
            week_start = today_start - timedelta(days=now.weekday())
            last_week_start = week_start - timedelta(weeks=1)
            start = last_week_start
            end = week_start
        case TimeRangePreset.THIS_MONTH:
            month_start = today_start.replace(day=1)
            start = month_start
            end = now
        case TimeRangePreset.LAST_MONTH:
            month_start = today_start.replace(day=1)
            last_month_end = month_start - timedelta(days=1)
            last_month_start = last_month_end.replace(day=1)
            start = last_month_start
            end = month_start
        case _:
            start = today_start.replace(day=1)
            end = now

    start_utc = start.astimezone(timezone.utc)
    end_utc = end.astimezone(timezone.utc)
    return start_utc, end_utc


def _resolve_time_range_to_day(
    time_range: TimeRangePreset,
    date_from: datetime | None,
    date_to: datetime | None,
) -> str:
    start_utc, end_utc = _resolve_time_range(time_range, date_from, date_to)
    end_manila = end_utc.astimezone(MANILA_TZ)
    if end_manila.hour == 0 and end_manila.minute == 0 and end_manila.second == 0:
        day = (end_manila - timedelta(days=1)).date()
    else:
        day = end_manila.date()
    return day.strftime("%Y-%m-%d")


def _date_range_str(
    date_from: datetime, date_to: datetime, end_exclusive: bool = False
) -> list[str]:
    dates = []
    d = date_from.date()
    end_date = date_to.date()
    exclude_end = end_exclusive and (
        date_to.hour == 0
        and date_to.minute == 0
        and date_to.second == 0
        and date_to.microsecond == 0
    )
    if exclude_end:
        while d < end_date:
            dates.append(d.strftime("%Y-%m-%d"))
            d += timedelta(days=1)
    else:
        while d <= end_date:
            dates.append(d.strftime("%Y-%m-%d"))
            d += timedelta(days=1)
    return dates


def _build_amount_bucket_case(model):
    amount_col = model.amount
    whens = []
    for label, min_val, max_val in AMOUNT_RANGES:
        if min_val is None:
            whens.append((amount_col < max_val, label))
        else:
            whens.append((and_(amount_col >= min_val, amount_col < max_val), label))
    return case(*whens, else_=None)


async def _aggregate_by_amount_range(
    session: AsyncSession,
    model: type,
    start_utc: datetime,
    end_utc: datetime,
) -> list[tuple[str, float, int]]:
    bucket_expr = _build_amount_bucket_case(model)
    base_filters = [
        model.source_created_at >= start_utc,
        model.source_created_at < end_utc,
        model.source_created_at.isnot(None),
        model.order_stats == "success",
        model.amount < 15000,
    ]
    stmt = (
        select(
            bucket_expr.label("amount_range"),
            func.coalesce(func.sum(model.amount), 0).label("total_amount"),
            func.count().label("count"),
        )
        .where(and_(*base_filters))
        .group_by(bucket_expr)
    )
    result = await session.execute(stmt)
    rows = result.all()
    by_range: dict[str, tuple[float, int]] = {}
    for r in rows:
        if r.amount_range is not None:
            by_range[r.amount_range] = (float(r.total_amount or 0), int(r.count or 0))
    output = []
    for label, _, _ in AMOUNT_RANGES:
        amt, cnt = by_range.get(label, (0.0, 0))
        output.append((label, amt, cnt))
    return output


def _generate_hour_buckets(start_utc: datetime, end_utc: datetime) -> list[tuple[datetime, datetime]]:
    buckets = []
    current = start_utc.replace(minute=0, second=0, microsecond=0)
    while current < end_utc:
        bucket_end = current + timedelta(hours=1)
        buckets.append((current, bucket_end))
        current = bucket_end
    return buckets


_METRICS_DECIMAL_KEYS = {
    "ggr", "deposit_amount", "withdrawal_amount", "bonus_amount",
    "bonus_deposit_amount", "ngr", "total_stake_amount", "total_payout_amount",
}
_METRICS_INT_KEYS = {
    "register_count", "active_count", "online_count",
    "deposit_count", "withdrawal_count", "bonus_count", "total_bet_count",
}


def _apply_running(entries: list[dict]) -> list[dict]:
    result = []
    cum_dec = {k: Decimal("0") for k in _METRICS_DECIMAL_KEYS}
    cum_int = {k: 0 for k in _METRICS_INT_KEYS}
    for e in entries:
        row = dict(e)
        for k in _METRICS_DECIMAL_KEYS:
            val = e.get(k)
            v = val if isinstance(val, Decimal) else Decimal(str(val or 0))
            cum_dec[k] = cum_dec[k] + v
            row[k] = cum_dec[k]
        for k in _METRICS_INT_KEYS:
            val = e.get(k) or 0
            cum_int[k] = cum_int[k] + int(val)
            row[k] = cum_int[k]
        result.append(row)
    return result


def _snapshot_entry_to_metadata(entry: dict) -> dict:
    return {
        "ggr": entry["ggr"] if isinstance(entry["ggr"], Decimal) else Decimal(str(entry["ggr"])),
        "register": int(entry.get("register_count", 0) or 0),
        "active": int(entry.get("active_count", 0) or 0),
        "online": int(entry.get("online_count", 0) or 0),
        "deposit_amount": entry["deposit_amount"]
        if isinstance(entry.get("deposit_amount"), Decimal)
        else Decimal(str(entry.get("deposit_amount", 0))),
        "deposit_count": int(entry.get("deposit_count", 0) or 0),
        "withdrawal_amount": entry["withdrawal_amount"]
        if isinstance(entry.get("withdrawal_amount"), Decimal)
        else Decimal(str(entry.get("withdrawal_amount", 0))),
        "withdrawal_count": int(entry.get("withdrawal_count", 0) or 0),
        "bonus_amount": entry["bonus_amount"]
        if isinstance(entry.get("bonus_amount"), Decimal)
        else Decimal(str(entry.get("bonus_amount", 0))),
        "bonus_count": int(entry.get("bonus_count", 0) or 0),
        "deposit_bonus_amount": entry.get("bonus_deposit_amount", Decimal("0"))
        if isinstance(entry.get("bonus_deposit_amount"), Decimal)
        else Decimal(str(entry.get("bonus_deposit_amount", 0))),
        "ngr": entry["ngr"] if isinstance(entry.get("ngr"), Decimal) else Decimal(str(entry.get("ngr", 0))),
        "total_stake_amount": entry["total_stake_amount"]
        if isinstance(entry.get("total_stake_amount"), Decimal)
        else Decimal(str(entry.get("total_stake_amount", 0))),
        "total_payout_amount": entry["total_payout_amount"]
        if isinstance(entry.get("total_payout_amount"), Decimal)
        else Decimal(str(entry.get("total_payout_amount", 0))),
        "total_bet_count": int(entry.get("total_bet_count", 0) or 0),
    }


def _entries_to_metadata(entries: list[dict]) -> dict:
    if not entries:
        return {
            "ggr": Decimal("0"), "register": 0, "active": 0, "online": 0,
            "deposit_amount": Decimal("0"), "deposit_count": 0,
            "withdrawal_amount": Decimal("0"), "withdrawal_count": 0,
            "bonus_amount": Decimal("0"), "bonus_count": 0,
            "deposit_bonus_amount": Decimal("0"), "ngr": Decimal("0"),
            "total_stake_amount": Decimal("0"), "total_payout_amount": Decimal("0"),
            "total_bet_count": 0,
        }
    totals = {
        "ggr": sum(e.get("ggr", Decimal("0")) if isinstance(e.get("ggr"), Decimal) else Decimal(str(e.get("ggr", 0))) for e in entries),
        "register": sum(e.get("register_count", 0) or 0 for e in entries),
        "active": sum(e.get("active_count", 0) or 0 for e in entries),
        "online": sum(e.get("online_count", 0) or 0 for e in entries),
        "deposit_amount": sum(e.get("deposit_amount", Decimal("0")) if isinstance(e.get("deposit_amount"), Decimal) else Decimal(str(e.get("deposit_amount", 0))) for e in entries),
        "deposit_count": sum(e.get("deposit_count", 0) or 0 for e in entries),
        "withdrawal_amount": sum(e.get("withdrawal_amount", Decimal("0")) if isinstance(e.get("withdrawal_amount"), Decimal) else Decimal(str(e.get("withdrawal_amount", 0))) for e in entries),
        "withdrawal_count": sum(e.get("withdrawal_count", 0) or 0 for e in entries),
        "bonus_amount": sum(e.get("bonus_amount", Decimal("0")) if isinstance(e.get("bonus_amount"), Decimal) else Decimal(str(e.get("bonus_amount", 0))) for e in entries),
        "bonus_count": sum(e.get("bonus_count", 0) or 0 for e in entries),
        "deposit_bonus_amount": sum(e.get("bonus_deposit_amount", Decimal("0")) if isinstance(e.get("bonus_deposit_amount"), Decimal) else Decimal(str(e.get("bonus_deposit_amount", 0))) for e in entries),
        "ngr": sum(e.get("ngr", Decimal("0")) if isinstance(e.get("ngr"), Decimal) else Decimal(str(e.get("ngr", 0))) for e in entries),
        "total_stake_amount": sum(e.get("total_stake_amount", Decimal("0")) if isinstance(e.get("total_stake_amount"), Decimal) else Decimal(str(e.get("total_stake_amount", 0))) for e in entries),
        "total_payout_amount": sum(e.get("total_payout_amount", Decimal("0")) if isinstance(e.get("total_payout_amount"), Decimal) else Decimal(str(e.get("total_payout_amount", 0))) for e in entries),
        "total_bet_count": sum(e.get("total_bet_count", 0) or 0 for e in entries),
    }
    return totals


async def _fetch_metrics_hourly(
    session: AsyncSession,
    start_utc: datetime,
    end_utc: datetime,
) -> list[dict]:
    stmt = (
        select(MetricsHistoryHourly)
        .where(
            MetricsHistoryHourly.hour_bucket >= start_utc,
            MetricsHistoryHourly.hour_bucket < end_utc,
        )
        .order_by(MetricsHistoryHourly.hour_bucket)
    )
    result = await session.execute(stmt)
    rows = result.scalars().all()

    entries = []
    for row in rows:
        raw_ggr = row.ggr or Decimal("0")
        entries.append({
            "date_time": row.hour_bucket.astimezone(MANILA_TZ),
            "ggr": -raw_ggr,
            "register_count": row.register_count or 0,
            "active_count": row.active_count or 0,
            "online_count": row.online_count or 0,
            "deposit_amount": row.deposit_amount or Decimal("0"),
            "deposit_count": row.deposit_count or 0,
            "withdrawal_amount": row.withdrawal_amount or Decimal("0"),
            "withdrawal_count": row.withdrawal_count or 0,
            "bonus_amount": row.bonus_amount or Decimal("0"),
            "bonus_count": row.bonus_count or 0,
            "bonus_deposit_amount": row.bonus_deposit_amount or Decimal("0"),
            "ngr": row.ngr or Decimal("0"),
            "total_stake_amount": row.total_stake_amount or Decimal("0"),
            "total_payout_amount": row.total_payout_amount or Decimal("0"),
            "total_bet_count": row.total_bet_count or 0,
        })
    return entries


async def _fetch_metrics_daily_simulated(
    session: AsyncSession,
    start_utc: datetime,
    end_utc: datetime,
    currency: str | None = None,
) -> list[dict]:
    snapshots = await _fetch_operation_stats_daily(session, start_utc, end_utc, currency=currency)
    entries: list[dict] = []
    for snapshot in snapshots:
        day_start = datetime.strptime(snapshot.day, "%Y-%m-%d").replace(tzinfo=MANILA_TZ)
        entries.append({
            "date_time": day_start,
            "ggr": snapshot.winloss,
            "register_count": snapshot.register,
            "active_count": snapshot.active,
            "online_count": snapshot.online,
            "deposit_amount": snapshot.deposit,
            "deposit_count": snapshot.deposit_count,
            "withdrawal_amount": snapshot.withdraw,
            "withdrawal_count": snapshot.withdrawal_count,
            "bonus_amount": snapshot.bonus,
            "bonus_count": snapshot.bonus_count,
            "bonus_deposit_amount": Decimal("0"),
            "ngr": snapshot.ngr,
            "total_stake_amount": snapshot.turnover,
            "total_payout_amount": snapshot.payout,
            "total_bet_count": snapshot.bet_count,
            "_monthly_accum_balance": snapshot.monthly_accum_balance,
        })
    return entries


async def _fetch_monthly_accum_balance_total(
    session: AsyncSession,
    day: str,
    currency: str | None = None,
) -> Decimal:
    start = datetime.strptime(day, "%Y-%m-%d").replace(tzinfo=MANILA_TZ).astimezone(timezone.utc)
    end = (datetime.strptime(day, "%Y-%m-%d") + timedelta(days=1)).replace(
        tzinfo=MANILA_TZ,
    ).astimezone(timezone.utc)
    snapshots = await _fetch_operation_stats_daily(session, start, end, currency=currency)
    if not snapshots:
        return Decimal("0")
    return snapshots[-1].monthly_accum_balance


def _require_hourly_metrics_range(time_range: TimeRangePreset) -> None:
    if time_range not in (
        TimeRangePreset.HOUR_1,
        TimeRangePreset.HOUR_3,
        TimeRangePreset.TODAY,
    ):
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail=(
                "Only time_range=1hr, 3hr, or today is supported without operation_stats. "
                "Daily presets require operation_stats."
            ),
        )


@router.get("/metrics-history", response_model=MetricsHistoryResponse)
async def get_metrics_history(
    _api_key: Annotated[str, Depends(verify_api_key)],
    session: Annotated[AsyncSession, Depends(get_async_session)],
    time_range: TimeRangePreset = Query(
        DEFAULT_ANALYTICS_TIME_RANGE,
        description="Predefined time range (1hr, 3hr, today, yesterday, this_week, last_week, this_month, last_month, custom)",
    ),
    date_from: datetime | None = Query(None, description="Custom range start"),
    date_to: datetime | None = Query(None, description="Custom range end"),
    value_type: Literal["actual", "running"] = Query(
        "actual",
        description="Actual (per-bucket) or Running (cumulative) values",
    ),
    user_type: Literal["normal", "streaming", "all"] = Query(
        "all",
        description="User type filter (upstream operation stats simulation only)",
    ),
    currency: str | None = Query(None, min_length=1, max_length=10),
):
    start_utc, end_utc = _resolve_time_range(time_range, date_from, date_to)

    is_static = time_range in (
        TimeRangePreset.YESTERDAY,
        TimeRangePreset.LAST_WEEK,
        TimeRangePreset.LAST_MONTH,
    )
    if is_static:
        bucket = start_utc.date().isoformat()
        ttl = settings.metrics_history_cache_ttl_static
    else:
        bucket = end_utc.strftime("%Y-%m-%dT%H")
        ttl = settings.metrics_history_cache_ttl

    cache_key = (
        f"analytics:metrics_history"
        f":{time_range.value}:{bucket}"
        f":{value_type}:{user_type}"
    )

    cached = await cache_get(cache_key)
    if cached is not None and isinstance(cached, dict):
        _log.debug("metrics_history cache hit", key=cache_key)
        return MetricsHistoryResponse.model_validate(cached)

    use_hourly = time_range in (
        TimeRangePreset.HOUR_1,
        TimeRangePreset.HOUR_3,
        TimeRangePreset.TODAY,
    )
    if use_hourly:
        entries = await _fetch_metrics_hourly(session, start_utc, end_utc)
        data_source = "computed_hr_values"
    else:
        entries = await _fetch_metrics_daily_simulated(
            session,
            start_utc,
            end_utc,
            currency=currency,
        )
        data_source = "computed_daily_values"

    running_daily_snapshots = (
        not use_hourly
        and bool(entries)
        and entries[0].get("_running_snapshot") is not None
    )

    period_metadata = _entries_to_metadata(entries)
    bonus_sum_period = period_metadata["bonus_amount"]
    last_day_str = entries[-1]["date_time"].strftime("%Y-%m-%d") if entries else None
    month_preset = (
        not use_hourly
        and time_range in (TimeRangePreset.THIS_MONTH, TimeRangePreset.LAST_MONTH)
        and bool(entries)
        and last_day_str is not None
    )

    if value_type == "running" and running_daily_snapshots:
        for e in entries:
            e.update(e.pop("_running_snapshot"))
        period_metadata = _snapshot_entry_to_metadata(entries[-1])

    if month_preset and last_day_str:
        period_metadata["ggr"] = await _fetch_monthly_accum_balance_total(
            session,
            last_day_str,
            currency=currency,
        )
        period_metadata["ngr"] = period_metadata["ggr"] - bonus_sum_period

    if value_type == "running" and not running_daily_snapshots:
        entries = _apply_running(entries)

    if value_type == "actual":
        for e in entries:
            e.pop("_running_snapshot", None)

    summary = (
        MetricsHistoryMetadata(**period_metadata)
        if value_type == "actual"
        else None
    )

    metadata = MetricsHistoryMetadata(**period_metadata)

    response_entries = [
        MetricsHistoryEntry(
            date_time=e["date_time"],
            ggr=e["ggr"],
            register_count=e["register_count"],
            active_count=e["active_count"],
            online_count=e["online_count"],
            deposit_amount=e["deposit_amount"],
            deposit_count=e["deposit_count"],
            withdrawal_amount=e["withdrawal_amount"],
            withdrawal_count=e["withdrawal_count"],
            bonus_amount=e["bonus_amount"],
            bonus_count=e["bonus_count"],
            bonus_deposit_amount=e.get("bonus_deposit_amount", Decimal("0")),
            ngr=e["ngr"],
            total_stake_amount=e["total_stake_amount"],
            total_payout_amount=e["total_payout_amount"],
            total_bet_count=e["total_bet_count"],
        )
        for e in entries
    ]

    generated_at = datetime.now(timezone.utc)
    start_manila = start_utc.astimezone(MANILA_TZ)
    end_manila = end_utc.astimezone(MANILA_TZ)

    response = MetricsHistoryResponse(
        time_filter=time_range.value,
        time_range_start=start_manila,
        time_range_end=end_manila,
        timezone="PHT",
        data_source=data_source,
        total_entries=len(response_entries),
        entries=response_entries,
        summary=summary,
        metadata=metadata,
        generated_at=generated_at,
    )

    await cache_set(
        cache_key,
        response.model_dump(mode="json"),
        ttl,
    )
    return response


@router.get("/radar-chart", response_model=RadarChartResponse)
async def get_radar_chart(
    _api_key: Annotated[str, Depends(verify_api_key)],
    session: Annotated[AsyncSession, Depends(get_async_session)],
    time_range: TimeRangePreset = Query(
        DEFAULT_ANALYTICS_TIME_RANGE,
        description="Predefined time range (1hr, 3hr, today, yesterday, this_week, last_week, this_month, last_month, custom)",
    ),
    date_from: datetime | None = Query(None),
    date_to: datetime | None = Query(None),
    user_type: Literal["normal", "streaming", "all"] = Query(
        "all",
        description="User type filter (upstream operation stats simulation only)",
    ),
    currency: str | None = Query(None, min_length=1, max_length=10),
):
    start_utc, end_utc = _resolve_time_range(time_range, date_from, date_to)

    is_static = time_range in (
        TimeRangePreset.YESTERDAY,
        TimeRangePreset.LAST_WEEK,
        TimeRangePreset.LAST_MONTH,
    )
    if is_static:
        bucket = start_utc.date().isoformat()
        ttl = settings.metrics_history_cache_ttl_static
    else:
        bucket = end_utc.strftime("%Y-%m-%dT%H")
        ttl = settings.metrics_history_cache_ttl

    cache_key = (
        f"analytics:radar_chart"
        f":{time_range.value}:{bucket}"
        f":{user_type}"
    )

    cached = await cache_get(cache_key)
    if cached is not None and isinstance(cached, dict):
        return RadarChartResponse.model_validate(cached)

    use_hourly = time_range in (
        TimeRangePreset.HOUR_1,
        TimeRangePreset.HOUR_3,
        TimeRangePreset.TODAY,
    )
    if use_hourly:
        entries = await _fetch_metrics_hourly(session, start_utc, end_utc)
    else:
        entries = await _fetch_metrics_daily_simulated(
            session,
            start_utc,
            end_utc,
            currency=currency,
        )
    metadata = _entries_to_metadata(entries)

    generated_at = datetime.now(timezone.utc)
    start_manila = start_utc.astimezone(MANILA_TZ)
    end_manila = end_utc.astimezone(MANILA_TZ)

    response = RadarChartResponse(
        time_filter=time_range.value,
        time_range_start=start_manila,
        time_range_end=end_manila,
        timezone="PHT",
        deposit=RadarChartMetric(
            amount=metadata["deposit_amount"],
            count=metadata["deposit_count"],
        ),
        withdrawal=RadarChartMetric(
            amount=metadata["withdrawal_amount"],
            count=metadata["withdrawal_count"],
        ),
        bonuses=RadarChartMetric(
            amount=metadata["bonus_amount"],
            count=metadata["bonus_count"],
        ),
        stakes=RadarChartMetric(
            amount=metadata["total_stake_amount"],
            count=metadata["total_bet_count"],
        ),
        payouts=RadarChartMetric(
            amount=metadata["total_payout_amount"],
            count=metadata["total_bet_count"],
        ),
        ggr=RadarChartMetric(
            amount=metadata["ggr"],
            count=0,
        ),
        generated_at=generated_at,
    )

    await cache_set(
        cache_key,
        response.model_dump(mode="json"),
        ttl,
    )
    return response


def _empty_financial_section() -> FinancialStatementSection:
    return FinancialStatementSection(
        total_amount=Decimal("0"),
        count=0,
        players_count=0,
        average_amount=Decimal("0"),
        avg_processing_time_seconds=0.0,
        max_processing_time_seconds=0.0,
    )


async def _fetch_processing_times(
    session: AsyncSession,
    model: type,
    start_utc: datetime,
    end_utc: datetime,
) -> tuple[float, float]:
    epoch_expr = func.extract("epoch", model.transaction_at - model.source_created_at)
    processing_case = case(
        (
            and_(
                model.transaction_at.isnot(None),
                model.source_created_at.isnot(None),
            ),
            epoch_expr,
        ),
        else_=None,
    )
    stmt = select(
        func.avg(processing_case).label("avg_sec"),
        func.max(processing_case).label("max_sec"),
    ).where(
        model.source_created_at >= start_utc,
        model.source_created_at < end_utc,
        model.source_created_at.isnot(None),
        model.order_stats == "success",
    )
    row = (await session.execute(stmt)).one()
    return float(row.avg_sec or 0), float(row.max_sec or 0)


async def _fetch_financial_section(
    session: AsyncSession,
    model: type,
    start_utc: datetime,
    end_utc: datetime,
    player_col,
) -> FinancialStatementSection:
    epoch_expr = func.extract("epoch", model.transaction_at - model.source_created_at)
    processing_case = case(
        (
            and_(
                model.transaction_at.isnot(None),
                model.source_created_at.isnot(None),
            ),
            epoch_expr,
        ),
        else_=None,
    )
    stmt = (
        select(
            func.coalesce(func.sum(model.amount), 0).label("total_amount"),
            func.count().label("count"),
            func.count(func.distinct(player_col)).label("players_count"),
            func.avg(processing_case).label("avg_processing"),
            func.max(processing_case).label("max_processing"),
        )
        .where(
            model.source_created_at >= start_utc,
            model.source_created_at < end_utc,
            model.source_created_at.isnot(None),
            model.order_stats == "success",
        )
    )
    row = (await session.execute(stmt)).one()
    count = int(row.count or 0)
    total_amount = _to_decimal(row.total_amount)
    return FinancialStatementSection(
        total_amount=total_amount,
        count=count,
        players_count=int(row.players_count or 0),
        average_amount=total_amount / count if count > 0 else Decimal("0"),
        avg_processing_time_seconds=float(row.avg_processing or 0),
        max_processing_time_seconds=float(row.max_processing or 0),
    )


async def _fetch_financial_from_simulated_opstats(
    session: AsyncSession,
    start_utc: datetime,
    end_utc: datetime,
    currency: str | None = None,
) -> tuple[FinancialStatementSection, FinancialStatementSection, FinancialStatementSection]:
    snapshots = await _fetch_operation_stats_daily(session, start_utc, end_utc, currency=currency)
    if not snapshots:
        empty = _empty_financial_section()
        return empty, empty, empty

    deposit_amount = sum((s.deposit for s in snapshots), Decimal("0"))
    deposit_count = sum((s.deposit_count for s in snapshots), 0)
    deposit_players = sum((s.deposit_players for s in snapshots), 0)
    withdrawal_amount = sum((s.withdraw for s in snapshots), Decimal("0"))
    withdrawal_count = sum((s.withdrawal_count for s in snapshots), 0)
    withdrawal_players = sum((s.withdrawal_players for s in snapshots), 0)
    bonus_amount = sum((s.bonus for s in snapshots), Decimal("0"))
    bonus_count = sum((s.bonus_count for s in snapshots), 0)

    dep_proc = await _fetch_processing_times(session, DepositOrder, start_utc, end_utc)
    wd_proc = await _fetch_processing_times(session, WithdrawOrder, start_utc, end_utc)
    bonus_section_raw = await _fetch_financial_section(
        session,
        BonusOrder,
        start_utc,
        end_utc,
        BonusOrder.player_account,
    )

    deposits = FinancialStatementSection(
        total_amount=deposit_amount,
        count=deposit_count,
        players_count=deposit_players,
        average_amount=deposit_amount / deposit_count if deposit_count > 0 else Decimal("0"),
        avg_processing_time_seconds=dep_proc[0],
        max_processing_time_seconds=dep_proc[1],
    )
    withdrawals = FinancialStatementSection(
        total_amount=withdrawal_amount,
        count=withdrawal_count,
        players_count=withdrawal_players,
        average_amount=withdrawal_amount / withdrawal_count if withdrawal_count > 0 else Decimal("0"),
        avg_processing_time_seconds=wd_proc[0],
        max_processing_time_seconds=wd_proc[1],
    )
    bonuses = FinancialStatementSection(
        total_amount=bonus_amount,
        count=bonus_count,
        players_count=bonus_section_raw.players_count,
        average_amount=bonus_amount / bonus_count if bonus_count > 0 else Decimal("0"),
        avg_processing_time_seconds=bonus_section_raw.avg_processing_time_seconds,
        max_processing_time_seconds=bonus_section_raw.max_processing_time_seconds,
    )
    return deposits, withdrawals, bonuses


@router.get("/kpis", response_model=KPIsResponse)
async def get_kpis(
    _api_key: Annotated[str, Depends(verify_api_key)],
    session: Annotated[AsyncSession, Depends(get_async_session)],
    time_range: TimeRangePreset = Query(DEFAULT_ANALYTICS_TIME_RANGE),
    date_from: datetime | None = Query(None),
    date_to: datetime | None = Query(None),
    user_type: Literal["normal", "streaming", "all"] | None = Query("all"),
    currency: str | None = Query(None, min_length=1, max_length=10),
):
    start_utc, end_utc = _resolve_time_range(time_range, date_from, date_to)
    snapshots = await _fetch_operation_stats_daily(
        session,
        start_utc,
        end_utc,
        currency=currency,
    )
    ggr = sum((s.winloss for s in snapshots), Decimal("0"))
    deposit_total = sum((s.deposit for s in snapshots), Decimal("0"))
    withdrawal_total = sum((s.withdraw for s in snapshots), Decimal("0"))
    bonus_total = sum((s.bonus for s in snapshots), Decimal("0"))
    active_players = sum((s.active for s in snapshots), 0)
    new_players = sum((s.register for s in snapshots), 0)
    valid_turnover = sum((s.turnover for s in snapshots), Decimal("0"))
    payout_total = sum((s.payout for s in snapshots), Decimal("0"))
    bet_count = sum((s.bet_count for s in snapshots), 0)
    online_players = max((s.online for s in snapshots), default=0)
    deposit_count = sum((s.deposit_count for s in snapshots), 0)
    withdrawal_count = sum((s.withdrawal_count for s in snapshots), 0)

    metrics = _row_to_kpi_metrics(
        ggr=ggr,
        deposit_total=deposit_total,
        withdrawal_total=withdrawal_total,
        bonus_total=bonus_total,
        active_player_count=active_players,
        new_player_count=new_players,
        valid_turnover=valid_turnover,
        payout_total=payout_total,
        bet_count=bet_count,
        online_player_count=online_players,
        deposit_count=deposit_count,
        withdrawal_count=withdrawal_count,
    )
    return KPIsResponse(
        time_period=TimePeriod(
            start=start_utc,
            end=end_utc,
            time_range=time_range.value,
        ),
        computed_at=datetime.now(timezone.utc),
        metrics=metrics,
    )


@router.get("/funnel", response_model=FunnelResponse)
async def get_funnel(
    _api_key: Annotated[str, Depends(verify_api_key)],
    session: Annotated[AsyncSession, Depends(get_async_session)],
    time_range: TimeRangePreset = Query(DEFAULT_ANALYTICS_TIME_RANGE),
    date_from: datetime | None = Query(None),
    date_to: datetime | None = Query(None),
    user_type: Literal["normal", "streaming", "all"] = Query("all"),
    currency: str | None = Query(None, min_length=1, max_length=10),
):
    start_utc, end_utc = _resolve_time_range(time_range, date_from, date_to)
    snapshots = await _fetch_operation_stats_daily(
        session,
        start_utc,
        end_utc,
        currency=currency,
    )
    if not snapshots:
        return FunnelResponse(stages=[], date_from="", date_to="")

    stages = [
        FunnelStage(stage="Registered", count=sum((s.register for s in snapshots), 0)),
        FunnelStage(stage="First Deposit", count=sum((s.first_deposit_users for s in snapshots), 0)),
        FunnelStage(stage="Active", count=sum((s.active for s in snapshots), 0)),
        FunnelStage(stage="Withdrawal", count=sum((s.withdrawal_players for s in snapshots), 0)),
        FunnelStage(stage="Repeat Deposit", count=sum((s.repeat_deposit_users for s in snapshots), 0)),
    ]
    return FunnelResponse(
        stages=stages,
        date_from=snapshots[0].day,
        date_to=snapshots[-1].day,
    )


@router.get(
    "/financial-statements/summary",
    response_model=FinancialStatementResponse,
)
async def get_financial_statements_summary(
    _api_key: Annotated[str, Depends(verify_api_key)],
    session: Annotated[AsyncSession, Depends(get_async_session)],
    time_range: TimeRangePreset = Query(DEFAULT_ANALYTICS_TIME_RANGE),
    date_from: datetime | None = Query(None),
    date_to: datetime | None = Query(None),
    transaction_types: list[str] | None = Query(default=None),
    currency: str | None = Query(None, min_length=1, max_length=10),
):
    start_utc, end_utc = _resolve_time_range(time_range, date_from, date_to)
    valid_types = {"deposit", "withdrawal", "bonus", "adjustment"}
    if transaction_types:
        types_set = set()
        for t in transaction_types:
            for part in (t or "").lower().split(","):
                if part.strip() in valid_types:
                    types_set.add(part.strip())
        types_set = types_set & valid_types
    else:
        types_set = valid_types
    if not types_set:
        types_set = valid_types

    op_dep, op_wd, op_bonus = await _fetch_financial_from_simulated_opstats(
        session,
        start_utc,
        end_utc,
        currency=currency,
    )
    deposits = op_dep if "deposit" in types_set else None
    withdrawals = op_wd if "withdrawal" in types_set else None
    bonuses = op_bonus if "bonus" in types_set else None
    adjustments = _empty_financial_section() if "adjustment" in types_set else None

    start_manila = start_utc.astimezone(MANILA_TZ)
    end_manila = end_utc.astimezone(MANILA_TZ)
    return FinancialStatementResponse(
        time_filter=time_range.value,
        time_range_start=start_manila,
        time_range_end=end_manila,
        timezone="PHT",
        deposits=deposits,
        withdrawals=withdrawals,
        bonuses=bonuses,
        adjustments=adjustments,
        generated_at=datetime.now(timezone.utc),
    )


@router.get("/time-series", response_model=TimeSeriesResponse)
async def get_time_series(
    _api_key: Annotated[str, Depends(verify_api_key)],
    session: Annotated[AsyncSession, Depends(get_async_session)],
    metric: Literal[
        "registrations-ftd",
        "deposits-withdrawals",
        "players",
        "by-channel",
    ] = Query(..., description="Time-series metric type"),
    time_range: TimeRangePreset = Query(DEFAULT_ANALYTICS_TIME_RANGE),
    date_from: datetime | None = Query(None),
    date_to: datetime | None = Query(None),
    user_type: Literal["normal", "streaming", "all"] = Query("all"),
    currency: str | None = Query(None, min_length=1, max_length=10),
):
    start_utc, end_utc = _resolve_time_range(time_range, date_from, date_to)
    dates = manila_days_in_half_open_utc_range(start_utc, end_utc)
    if not dates:
        return TimeSeriesResponse(metric=metric, data=[])

    if metric in {"registrations-ftd", "deposits-withdrawals", "players"}:
        snapshots = await _fetch_operation_stats_daily(
            session,
            start_utc,
            end_utc,
            currency=currency,
        )
        by_day = {s.day: s for s in snapshots}
        if metric == "registrations-ftd":
            data = [
                TimeSeriesDataPoint(
                    day=d,
                    registrations=_to_int(by_day.get(d).register if d in by_day else 0),
                    first_time_deposits=_to_int(by_day.get(d).first_deposit_users if d in by_day else 0),
                )
                for d in dates
            ]
        elif metric == "deposits-withdrawals":
            data = [
                TimeSeriesDataPoint(
                    day=d,
                    deposit_amount=float(by_day.get(d).deposit if d in by_day else Decimal("0")),
                    withdrawal_amount=float(by_day.get(d).withdraw if d in by_day else Decimal("0")),
                )
                for d in dates
            ]
        else:
            data = [
                TimeSeriesDataPoint(
                    day=d,
                    active_players=_to_int(by_day.get(d).active if d in by_day else 0),
                    online_players=_to_int(by_day.get(d).online if d in by_day else 0),
                )
                for d in dates
            ]
        return TimeSeriesResponse(metric=metric, data=data)

    def _map_channel(raw: str | None) -> str:
        if not raw:
            return "Unknown"
        u = raw.upper()
        if "GCASH" in u or "G_CASH" in u:
            return "Gcash"
        if "MAYA" in u or "PAYMAYA" in u:
            return "Maya"
        if "QRPH" in u or "QR" in u:
            return "Qrph"
        if "BANK" in u or "TRANSFER" in u:
            return "Bank"
        return raw

    dep_stmt = (
        select(
            func.date(DepositOrder.source_created_at).label("day"),
            DepositOrder.payment_channel,
            func.sum(DepositOrder.amount).label("amount"),
        )
        .where(
            DepositOrder.source_created_at >= start_utc,
            DepositOrder.source_created_at < end_utc,
            DepositOrder.source_created_at.isnot(None),
            DepositOrder.order_stats == "success",
        )
        .group_by(func.date(DepositOrder.source_created_at), DepositOrder.payment_channel)
    )
    dep_result = await session.execute(dep_stmt)
    dep_by_day: dict[str, dict[str, float]] = {}
    for r in dep_result.all():
        day_str = r.day.strftime("%Y-%m-%d") if r.day else ""
        if day_str not in dep_by_day:
            dep_by_day[day_str] = {}
        ch = _map_channel(r.payment_channel)
        dep_by_day[day_str][ch] = dep_by_day[day_str].get(ch, 0) + float(r.amount or 0)

    wd_stmt = (
        select(
            func.date(WithdrawOrder.source_created_at).label("day"),
            WithdrawOrder.provider_name,
            WithdrawOrder.bank_item_type,
            func.sum(WithdrawOrder.amount).label("amount"),
        )
        .where(
            WithdrawOrder.source_created_at >= start_utc,
            WithdrawOrder.source_created_at < end_utc,
            WithdrawOrder.source_created_at.isnot(None),
            WithdrawOrder.order_stats == "success",
        )
        .group_by(
            func.date(WithdrawOrder.source_created_at),
            WithdrawOrder.provider_name,
            WithdrawOrder.bank_item_type,
        )
    )
    wd_result = await session.execute(wd_stmt)
    wd_by_day: dict[str, dict[str, float]] = {}
    for r in wd_result.all():
        day_str = r.day.strftime("%Y-%m-%d") if r.day else ""
        if day_str not in wd_by_day:
            wd_by_day[day_str] = {}
        ch = _map_channel(r.provider_name or r.bank_item_type)
        wd_by_day[day_str][ch] = wd_by_day[day_str].get(ch, 0) + float(r.amount or 0)

    data = []
    for d in dates:
        dep_channels = dep_by_day.get(d, {})
        wd_channels = wd_by_day.get(d, {})
        data.append(
            TimeSeriesDataPoint(
                day=d,
                deposit_by_channel=dep_channels if dep_channels else None,
                withdrawal_by_channel=wd_channels if wd_channels else None,
            )
        )

    return TimeSeriesResponse(metric=metric, data=data)


@router.get(
    "/deposit-withdrawal-time-series",
    response_model=DepositWithdrawalTimeSeriesResponse,
)
async def get_deposit_withdrawal_time_series(
    _api_key: Annotated[str, Depends(verify_api_key)],
    session: Annotated[AsyncSession, Depends(get_async_session)],
    transaction_type: Literal["deposit", "withdrawal"] = Query(
        ..., description="Which flow to report"
    ),
    breakdown_by: Literal["payment_channel", "payment_method"] = Query(
        ..., description="Grouping dimension"
    ),
    time_range: TimeRangePreset = Query(DEFAULT_ANALYTICS_TIME_RANGE),
    date_from: datetime | None = Query(None),
    date_to: datetime | None = Query(None),
):
    date_from_resolved, date_to_resolved = _resolve_time_range(
        time_range, date_from, date_to
    )
    start_utc = date_from_resolved.astimezone(timezone.utc)
    date_to_utc = date_to_resolved.astimezone(timezone.utc)
    end_exclusive = date_to_utc + timedelta(seconds=1)

    use_hourly = time_range in (
        TimeRangePreset.HOUR_1,
        TimeRangePreset.HOUR_3,
        TimeRangePreset.TODAY,
        TimeRangePreset.YESTERDAY,
    ) or (
        time_range == TimeRangePreset.CUSTOM
        and (end_exclusive - start_utc) <= timedelta(days=1)
    )

    if transaction_type == "deposit":
        model: Any = DepositOrder
        if breakdown_by == "payment_channel":
            group_field = func.coalesce(DepositOrder.payment_channel, "Unknown")
        else:
            group_field = func.coalesce(DepositOrder.payment_method, "Unknown")
    else:
        model = WithdrawOrder
        if breakdown_by == "payment_channel":
            group_field = func.coalesce(WithdrawOrder.provider_name, "Unknown")
        else:
            group_field = func.coalesce(WithdrawOrder.bank_item_type, "Unknown")

    base_filters = [
        model.source_created_at >= start_utc,
        model.source_created_at < end_exclusive,
        model.source_created_at.isnot(None),
        model.order_stats == "success",
    ]

    if use_hourly:
        bucket_expr = func.date_trunc("hour", model.source_created_at)
        buckets = _generate_hour_buckets(start_utc, end_exclusive)
        bucket_labels = [h_start.strftime("%Y-%m-%dT%H:00") for h_start, _ in buckets]
        time_range_start_str = start_utc.strftime("%Y-%m-%dT%H:00")
        time_range_end_str = (end_exclusive - timedelta(seconds=1)).strftime("%Y-%m-%dT%H:00")
    else:
        bucket_expr = func.date(model.source_created_at)
        last_moment = end_exclusive - timedelta(seconds=1)
        dates = _date_range_str(start_utc, last_moment)
        bucket_labels = dates
        time_range_start_str = dates[0] if dates else start_utc.strftime("%Y-%m-%d")
        time_range_end_str = dates[-1] if dates else last_moment.strftime("%Y-%m-%d")

    stmt = (
        select(
            bucket_expr.label("bucket"),
            group_field.label("category"),
            func.sum(model.amount).label("amount"),
        )
        .where(and_(*base_filters))
        .group_by(bucket_expr, group_field)
    )
    result = await session.execute(stmt)
    rows = result.all()

    by_bucket: dict[str, dict[str, float]] = {}
    for r in rows:
        if use_hourly and r.bucket:
            bucket_str = r.bucket.strftime("%Y-%m-%dT%H:00")
        elif not use_hourly and r.bucket:
            bucket_str = r.bucket.strftime("%Y-%m-%d") if hasattr(r.bucket, "strftime") else str(r.bucket)
        else:
            continue
        if bucket_str not in by_bucket:
            by_bucket[bucket_str] = {}
        cat = r.category or "Unknown"
        by_bucket[bucket_str][cat] = by_bucket[bucket_str].get(cat, 0) + float(r.amount or 0)

    data = [
        DepositWithdrawalTimeSeriesPoint(
            bucket=b,
            amounts=by_bucket.get(b, {}),
        )
        for b in bucket_labels
    ]

    return DepositWithdrawalTimeSeriesResponse(
        transaction_type=transaction_type,
        breakdown_by=breakdown_by,
        granularity="hourly" if use_hourly else "daily",
        data=data,
        time_range_start=time_range_start_str,
        time_range_end=time_range_end_str,
    )


@router.get("/channels/deposits", response_model=ChannelsDepositsResponse)
async def get_channels_deposits(
    _api_key: Annotated[str, Depends(verify_api_key)],
    session: Annotated[AsyncSession, Depends(get_async_session)],
    time_range: TimeRangePreset = Query(DEFAULT_ANALYTICS_TIME_RANGE),
    date_from: datetime | None = Query(None),
    date_to: datetime | None = Query(None),
    breakdown: Annotated[
        Literal["channels", "providers", "both"],
        Query(),
    ] = "both",
):
    date_from_resolved, date_to_resolved = _resolve_time_range(
        time_range, date_from, date_to
    )
    start_utc = date_from_resolved.replace(tzinfo=timezone.utc)
    end_utc = (date_to_resolved + timedelta(days=1)).replace(tzinfo=timezone.utc)

    base_filter = and_(
        DepositOrder.source_created_at >= start_utc,
        DepositOrder.source_created_at < end_utc,
        DepositOrder.source_created_at.isnot(None),
        DepositOrder.order_stats == "success",
    )

    channels_rows: list = []
    providers_rows: list = []

    if breakdown in ("channels", "both"):
        channels_stmt = (
            select(
                func.coalesce(DepositOrder.payment_method, "Unknown").label("channel"),
                func.sum(DepositOrder.amount).label("amount"),
                func.count().label("count"),
            )
            .where(base_filter)
            .group_by(DepositOrder.payment_method)
        )
        channels_result = await session.execute(channels_stmt)
        channels_rows = list(channels_result.all())

    if breakdown in ("providers", "both"):
        providers_stmt = (
            select(
                func.coalesce(
                    DepositOrder.payment_channel, "Unknown"
                ).label("provider"),
                func.sum(DepositOrder.amount).label("amount"),
                func.count().label("count"),
            )
            .where(base_filter)
            .group_by(DepositOrder.payment_channel)
        )
        providers_result = await session.execute(providers_stmt)
        providers_rows = list(providers_result.all())

    total_amount = sum(float(r.amount or 0) for r in channels_rows) or sum(
        float(r.amount or 0) for r in providers_rows
    )
    total_count = sum(int(r.count or 0) for r in channels_rows) or sum(
        int(r.count or 0) for r in providers_rows
    )

    channels = [
        ChannelBreakdown(
            channel=r.channel or "Unknown",
            amount=float(r.amount or 0),
            count=int(r.count or 0),
            percentage=round((float(r.amount or 0) / total_amount * 100), 2)
            if total_amount > 0
            else 0.0,
        )
        for r in channels_rows
    ]
    providers = [
        ProviderBreakdown(
            provider=r.provider or "Unknown",
            amount=float(r.amount or 0),
            count=int(r.count or 0),
            percentage=round((float(r.amount or 0) / total_amount * 100), 2)
            if total_amount > 0
            else 0.0,
        )
        for r in providers_rows
    ]
    return ChannelsDepositsResponse(
        channels=channels,
        providers=providers,
        total_amount=total_amount,
        total_count=total_count,
    )


@router.get("/channels/withdrawals", response_model=ChannelsDepositsResponse)
async def get_channels_withdrawals(
    _api_key: Annotated[str, Depends(verify_api_key)],
    session: Annotated[AsyncSession, Depends(get_async_session)],
    time_range: TimeRangePreset = Query(DEFAULT_ANALYTICS_TIME_RANGE),
    date_from: datetime | None = Query(None),
    date_to: datetime | None = Query(None),
    breakdown: Annotated[
        Literal["channels", "providers", "both"],
        Query(),
    ] = "both",
):
    date_from_resolved, date_to_resolved = _resolve_time_range(
        time_range, date_from, date_to
    )
    start_utc = date_from_resolved.replace(tzinfo=timezone.utc)
    end_utc = (date_to_resolved + timedelta(days=1)).replace(tzinfo=timezone.utc)

    base_filter = and_(
        WithdrawOrder.source_created_at >= start_utc,
        WithdrawOrder.source_created_at < end_utc,
        WithdrawOrder.source_created_at.isnot(None),
        WithdrawOrder.order_stats == "success",
    )

    channels_rows: list = []
    providers_rows: list = []

    if breakdown in ("channels", "both"):
        channels_stmt = (
            select(
                func.coalesce(
                    WithdrawOrder.bank_item_type, "Unknown"
                ).label("channel"),
                func.sum(WithdrawOrder.amount).label("amount"),
                func.count().label("count"),
            )
            .where(base_filter)
            .group_by(WithdrawOrder.bank_item_type)
        )
        channels_result = await session.execute(channels_stmt)
        channels_rows = list(channels_result.all())

    if breakdown in ("providers", "both"):
        providers_stmt = (
            select(
                func.coalesce(
                    WithdrawOrder.provider_name, "Unknown"
                ).label("provider"),
                func.sum(WithdrawOrder.amount).label("amount"),
                func.count().label("count"),
            )
            .where(base_filter)
            .group_by(WithdrawOrder.provider_name)
        )
        providers_result = await session.execute(providers_stmt)
        providers_rows = list(providers_result.all())

    total_amount = sum(float(r.amount or 0) for r in channels_rows) or sum(
        float(r.amount or 0) for r in providers_rows
    )
    total_count = sum(int(r.count or 0) for r in channels_rows) or sum(
        int(r.count or 0) for r in providers_rows
    )

    channels = [
        ChannelBreakdown(
            channel=r.channel or "Unknown",
            amount=float(r.amount or 0),
            count=int(r.count or 0),
            percentage=round((float(r.amount or 0) / total_amount * 100), 2)
            if total_amount > 0
            else 0.0,
        )
        for r in channels_rows
    ]
    providers = [
        ProviderBreakdown(
            provider=r.provider or "Unknown",
            amount=float(r.amount or 0),
            count=int(r.count or 0),
            percentage=round((float(r.amount or 0) / total_amount * 100), 2)
            if total_amount > 0
            else 0.0,
        )
        for r in providers_rows
    ]
    return ChannelsDepositsResponse(
        channels=channels,
        providers=providers,
        total_amount=total_amount,
        total_count=total_count,
    )


@router.get("/top-depositors", response_model=TopDepositorsResponse)
async def get_top_depositors(
    _api_key: Annotated[str, Depends(verify_api_key)],
    session: Annotated[AsyncSession, Depends(get_async_session)],
    time_range: TimeRangePreset = Query(DEFAULT_ANALYTICS_TIME_RANGE),
    date_from: datetime | None = Query(None),
    date_to: datetime | None = Query(None),
    page: int = Query(1, ge=1),
    limit: int = Query(10, ge=1, le=100),
):
    date_from_resolved, date_to_resolved = _resolve_time_range(
        time_range, date_from, date_to
    )
    start_utc = date_from_resolved.replace(tzinfo=timezone.utc)
    end_utc = (date_to_resolved + timedelta(days=1)).replace(tzinfo=timezone.utc)

    base_filters = [
        DepositOrder.source_created_at >= start_utc,
        DepositOrder.source_created_at < end_utc,
        DepositOrder.source_created_at.isnot(None),
        DepositOrder.order_stats == "success",
    ]
    subq = (
        select(DepositOrder.player_account)
        .where(and_(*base_filters))
        .group_by(DepositOrder.player_account)
    )
    count_result = await session.execute(select(func.count()).select_from(subq.subquery()))
    total = count_result.scalar_one() or 0
    total_pages = (total + limit - 1) // limit if total > 0 else 0

    offset = (page - 1) * limit
    stmt = (
        select(
            DepositOrder.player_account,
            func.coalesce(func.sum(DepositOrder.amount), 0).label("amount"),
            func.count().label("count"),
        )
        .where(and_(*base_filters))
        .group_by(DepositOrder.player_account)
        .order_by(func.sum(DepositOrder.amount).desc())
        .offset(offset)
        .limit(limit)
    )
    result = await session.execute(stmt)
    rows = result.all()
    return TopDepositorsResponse(
        time_period=TimePeriod(
            start=date_from_resolved,
            end=date_to_resolved,
            time_range=time_range.value,
        ),
        rows=[
            TopDepositorItem(
                player_account=r.player_account or "Unknown",
                amount=float(r.amount or 0),
                count=int(r.count or 0),
            )
            for r in rows
        ],
        page=page,
        limit=limit,
        total=total,
        total_pages=total_pages,
        generated_at=datetime.now(timezone.utc),
    )


@router.get("/top-withdrawers", response_model=TopWithdrawersResponse)
async def get_top_withdrawers(
    _api_key: Annotated[str, Depends(verify_api_key)],
    session: Annotated[AsyncSession, Depends(get_async_session)],
    time_range: TimeRangePreset = Query(DEFAULT_ANALYTICS_TIME_RANGE),
    date_from: datetime | None = Query(None),
    date_to: datetime | None = Query(None),
    page: int = Query(1, ge=1),
    limit: int = Query(10, ge=1, le=100),
):
    date_from_resolved, date_to_resolved = _resolve_time_range(
        time_range, date_from, date_to
    )
    start_utc = date_from_resolved.replace(tzinfo=timezone.utc)
    end_utc = (date_to_resolved + timedelta(days=1)).replace(tzinfo=timezone.utc)

    base_filters = [
        WithdrawOrder.source_created_at >= start_utc,
        WithdrawOrder.source_created_at < end_utc,
        WithdrawOrder.source_created_at.isnot(None),
        WithdrawOrder.order_stats == "success",
    ]
    subq = (
        select(WithdrawOrder.player_account)
        .where(and_(*base_filters))
        .group_by(WithdrawOrder.player_account)
    )
    count_result = await session.execute(select(func.count()).select_from(subq.subquery()))
    total = count_result.scalar_one() or 0
    total_pages = (total + limit - 1) // limit if total > 0 else 0

    offset = (page - 1) * limit
    stmt = (
        select(
            WithdrawOrder.player_account,
            func.coalesce(func.sum(WithdrawOrder.amount), 0).label("amount"),
            func.count().label("count"),
        )
        .where(and_(*base_filters))
        .group_by(WithdrawOrder.player_account)
        .order_by(func.sum(WithdrawOrder.amount).desc())
        .offset(offset)
        .limit(limit)
    )
    result = await session.execute(stmt)
    rows = result.all()
    return TopWithdrawersResponse(
        time_period=TimePeriod(
            start=date_from_resolved,
            end=date_to_resolved,
            time_range=time_range.value,
        ),
        rows=[
            TopWithdrawerItem(
                player_account=r.player_account or "Unknown",
                amount=float(r.amount or 0),
                count=int(r.count or 0),
            )
            for r in rows
        ],
        page=page,
        limit=limit,
        total=total,
        total_pages=total_pages,
        generated_at=datetime.now(timezone.utc),
    )


@router.get("/top-processors", response_model=TopProcessorsResponse)
async def get_top_processors(
    _api_key: Annotated[str, Depends(verify_api_key)],
    session: Annotated[AsyncSession, Depends(get_async_session)],
    time_range: TimeRangePreset = Query(DEFAULT_ANALYTICS_TIME_RANGE),
    date_from: datetime | None = Query(None),
    date_to: datetime | None = Query(None),
    limit: int = Query(10, ge=1, le=100),
):
    date_from_resolved, date_to_resolved = _resolve_time_range(
        time_range, date_from, date_to
    )
    start_utc = date_from_resolved.replace(tzinfo=timezone.utc)
    end_utc = (date_to_resolved + timedelta(days=1)).replace(tzinfo=timezone.utc)

    processor_expr = func.coalesce(
        func.jsonb_extract_path_text(
            cast(WithdrawOrder.auditor, JSONB), "audit", "manager_account"
        ),
        func.jsonb_extract_path_text(
            cast(WithdrawOrder.auditor, JSONB), "service", "manager_account"
        ),
        func.jsonb_extract_path_text(
            cast(WithdrawOrder.auditor, JSONB), "finance", "manager_account"
        ),
    )

    epoch_expr = func.extract(
        "epoch",
        WithdrawOrder.transaction_at - WithdrawOrder.source_created_at,
    )
    processing_case = case(
        (
            and_(
                WithdrawOrder.transaction_at.isnot(None),
                WithdrawOrder.source_created_at.isnot(None),
            ),
            epoch_expr,
        ),
        else_=None,
    )
    stmt = (
        select(
            processor_expr.label("user_account"),
            func.count().label("count"),
            func.coalesce(func.sum(WithdrawOrder.amount), 0).label("amount"),
            func.avg(processing_case).label("avg_seconds"),
            func.max(processing_case).label("max_seconds"),
        )
        .where(
            WithdrawOrder.source_created_at >= start_utc,
            WithdrawOrder.source_created_at < end_utc,
            WithdrawOrder.source_created_at.isnot(None),
            WithdrawOrder.order_stats == "success",
            WithdrawOrder.auditor.isnot(None),
            processor_expr.isnot(None),
            processor_expr != "",
        )
        .group_by(processor_expr)
        .order_by(func.sum(WithdrawOrder.amount).desc())
        .limit(limit)
    )
    result = await session.execute(stmt)
    rows = result.all()
    return TopProcessorsResponse(
        time_period=TimePeriod(
            start=date_from_resolved,
            end=date_to_resolved,
            time_range=time_range.value,
        ),
        rows=[
            TopProcessorItem(
                user_account=r.user_account or "Unknown",
                count=int(r.count or 0),
                amount=float(r.amount or 0),
                avg_time_minutes=round(float(r.avg_seconds or 0) / 60, 2),
                longest_delayed_hours=round(float(r.max_seconds or 0) / 3600, 2),
            )
            for r in rows
        ],
        limit=limit,
        generated_at=datetime.now(timezone.utc),
    )


@router.get("/amount-range-tables", response_model=AmountRangeTablesResponse)
async def get_amount_range_tables(
    _api_key: Annotated[str, Depends(verify_api_key)],
    session: Annotated[AsyncSession, Depends(get_async_session)],
    time_range: TimeRangePreset = Query(DEFAULT_ANALYTICS_TIME_RANGE),
    date_from: datetime | None = Query(None),
    date_to: datetime | None = Query(None),
):
    date_from_resolved, date_to_resolved = _resolve_time_range(
        time_range, date_from, date_to
    )
    start_utc = date_from_resolved.replace(tzinfo=timezone.utc)
    end_utc = (date_to_resolved + timedelta(days=1)).replace(tzinfo=timezone.utc)

    dep_rows = await _aggregate_by_amount_range(
        session, DepositOrder, start_utc, end_utc
    )
    wd_rows = await _aggregate_by_amount_range(
        session, WithdrawOrder, start_utc, end_utc
    )

    dep_total_amount = sum(amt for _, amt, _ in dep_rows)
    dep_total_count = sum(cnt for _, _, cnt in dep_rows)
    wd_total_amount = sum(amt for _, amt, _ in wd_rows)
    wd_total_count = sum(cnt for _, _, cnt in wd_rows)

    return AmountRangeTablesResponse(
        time_period=TimePeriod(
            start=date_from_resolved,
            end=date_to_resolved,
            time_range=time_range.value,
        ),
        deposits=AmountRangeSection(
            rows=[
                AmountRangeRow(
                    amount_range=label,
                    total_amount=amt,
                    total_transaction_count=cnt,
                )
                for label, amt, cnt in dep_rows
            ],
            grand_total_amount=dep_total_amount,
            grand_total_count=dep_total_count,
        ),
        withdrawals=AmountRangeSection(
            rows=[
                AmountRangeRow(
                    amount_range=label,
                    total_amount=amt,
                    total_transaction_count=cnt,
                )
                for label, amt, cnt in wd_rows
            ],
            grand_total_amount=wd_total_amount,
            grand_total_count=wd_total_count,
        ),
        generated_at=datetime.now(timezone.utc),
    )


@router.get("/market-saturation", response_model=MarketSaturationResponse)
async def get_market_saturation(
    _api_key: Annotated[str, Depends(verify_api_key)],
    session: Annotated[AsyncSession, Depends(get_async_session)],
    time_range: TimeRangePreset = Query(DEFAULT_ANALYTICS_TIME_RANGE),
    date_from: datetime | None = Query(None),
    date_to: datetime | None = Query(None),
):
    start_utc, end_utc = _resolve_time_range(time_range, date_from, date_to)
    start_manila = start_utc.astimezone(MANILA_TZ)
    end_manila = end_utc.astimezone(MANILA_TZ)

    day_str = _resolve_time_range_to_day(time_range, date_from, date_to)
    stmt = (
        select(
            MarketSaturationDaily.city,
            MarketSaturationDaily.active_count,
            MarketSaturationDaily.registered_count,
            MarketSaturationDaily.login_count,
            MarketSaturationDaily.activity_rate_percentage,
        )
        .where(MarketSaturationDaily.day == day_str)
    )
    result = await session.execute(stmt)
    rows = result.all()
    if not rows:
        latest_stmt = select(func.max(MarketSaturationDaily.day)).select_from(
            MarketSaturationDaily
        )
        latest_result = await session.execute(latest_stmt)
        latest_day = latest_result.scalar_one_or_none()
        if latest_day:
            day_str = latest_day
            stmt = (
                select(
                    MarketSaturationDaily.city,
                    MarketSaturationDaily.active_count,
                    MarketSaturationDaily.registered_count,
                    MarketSaturationDaily.login_count,
                    MarketSaturationDaily.activity_rate_percentage,
                )
                .where(MarketSaturationDaily.day == day_str)
            )
            result = await session.execute(stmt)
            rows = result.all()
    cities = [
        MarketSaturationCity(
            city=r.city or "Unknown",
            active_count=r.active_count or 0,
            registered_count=r.registered_count or 0,
            login_count=r.login_count or 0,
            activity_rate_percentage=float(r.activity_rate_percentage or 0),
        )
        for r in rows
    ]
    return MarketSaturationResponse(
        time_filter=time_range.value,
        time_range_start=start_manila,
        time_range_end=end_manila,
        timezone="PHT",
        day=day_str,
        cities=cities,
        generated_at=datetime.now(timezone.utc),
    )


@router.get("/top-players", response_model=TopPlayersResponse)
async def get_top_players(
    _api_key: Annotated[str, Depends(verify_api_key)],
    session: Annotated[AsyncSession, Depends(get_async_session)],
    player_type: Literal["winning", "losing"] = Query(
        ..., alias="type", description="winning or losing"
    ),
    time_range: TimeRangePreset = Query(DEFAULT_ANALYTICS_TIME_RANGE),
    date_from: datetime | None = Query(None),
    date_to: datetime | None = Query(None),
    limit: int = Query(10, ge=1, le=100),
):
    if time_range != TimeRangePreset.CUSTOM:
        period = PRESET_TO_PERIOD.get(time_range)
        if period:
            stmt = (
                select(TopPlayersSnapshot)
                .where(
                    TopPlayersSnapshot.period == period,
                    TopPlayersSnapshot.player_type == player_type,
                )
                .order_by(TopPlayersSnapshot.rank)
                .limit(limit)
            )
            result = await session.execute(stmt)
            rows = result.scalars().all()
            return TopPlayersResponse(
                type=player_type,
                players=[
                    TopPlayerItem(
                        account=r.player_account,
                        net_winning=float(r.net_winning),
                        rank=r.rank,
                    )
                    for r in rows
                ],
                limit=limit,
            )

    return TopPlayersResponse(type=player_type, players=[], limit=limit)


@router.get("/top-games", response_model=TopGamesResponse)
async def get_top_games(
    _api_key: Annotated[str, Depends(verify_api_key)],
    session: Annotated[AsyncSession, Depends(get_async_session)],
    time_range: TimeRangePreset = Query(DEFAULT_ANALYTICS_TIME_RANGE),
    date_from: datetime | None = Query(None),
    date_to: datetime | None = Query(None),
    limit: int = Query(10, ge=1, le=100),
):
    if time_range != TimeRangePreset.CUSTOM:
        period = PRESET_TO_PERIOD.get(time_range)
        if period:
            stmt = (
                select(TopGamesSnapshot)
                .where(TopGamesSnapshot.period == period)
                .order_by(TopGamesSnapshot.rank)
                .limit(limit)
            )
            result = await session.execute(stmt)
            rows = result.scalars().all()
            return TopGamesResponse(
                games=[
                    TopGameItem(
                        game_name=r.game_name or "Unknown",
                        player_count=r.player_count,
                        net_winning=float(r.net_winning),
                        rank=r.rank,
                    )
                    for r in rows
                ],
                limit=limit,
            )

    return TopGamesResponse(games=[], limit=limit)


@router.get("/top-providers", response_model=TopProvidersResponse)
async def get_top_providers(
    _api_key: Annotated[str, Depends(verify_api_key)],
    session: Annotated[AsyncSession, Depends(get_async_session)],
    time_range: TimeRangePreset = Query(DEFAULT_ANALYTICS_TIME_RANGE),
    date_from: datetime | None = Query(None),
    date_to: datetime | None = Query(None),
    limit: int = Query(10, ge=1, le=100),
):
    if time_range != TimeRangePreset.CUSTOM:
        period = PRESET_TO_PERIOD.get(time_range)
        if period:
            stmt = (
                select(TopProvidersSnapshot)
                .where(TopProvidersSnapshot.period == period)
                .order_by(TopProvidersSnapshot.rank)
                .limit(limit)
            )
            result = await session.execute(stmt)
            rows = result.scalars().all()
            return TopProvidersResponse(
                providers=[
                    TopProviderItem(
                        provider=r.provider or "Unknown",
                        player_count=r.player_count,
                        net_winning=float(r.net_winning),
                        rank=r.rank,
                    )
                    for r in rows
                ],
                limit=limit,
            )

    return TopProvidersResponse(providers=[], limit=limit)


def _run_analytics_backfill_sync(
    start_str: str,
    end_str: str,
    tables: list[str],
) -> dict:
    results: dict[str, dict] = {}
    if "bet_log_5min_rollup" in tables:
        r = compute_bet_log_5min_rollup.apply(
            kwargs={"date_from": start_str, "date_to": end_str}
        )
        results["bet_log_5min_rollup"] = r.get()
    if "market_saturation" in tables:
        r = compute_market_saturation_daily.apply(
            kwargs={"date_from": start_str, "date_to": end_str}
        )
        results["market_saturation"] = r.get()
    if "top_snapshots" in tables:
        r = compute_top_snapshots.apply()
        results["top_snapshots"] = r.get()
    if "metrics_hourly" in tables:
        r = compute_metrics_hourly.apply(
            kwargs={"date_from": start_str, "date_to": end_str}
        )
        results["metrics_hourly"] = r.get()
    return {"start_date": start_str, "end_date": end_str, "results": results}


@router.post("/backfill", response_model=AnalyticsBackfillResponse)
async def start_analytics_backfill(
    _api_key: Annotated[str, Depends(verify_api_key)],
    request: AnalyticsBackfillRequest = Body(...),
):
    start = datetime.combine(request.start_date, datetime.min.time())
    end = datetime.combine(request.end_date, datetime.min.time())
    if start > end:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail="start_date must be before end_date",
        )
    valid_tables = {
        "bet_log_5min_rollup",
        "market_saturation",
        "top_snapshots",
        "metrics_hourly",
    }
    invalid = set(request.tables) - valid_tables
    if invalid:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail=f"Invalid tables: {invalid}. Valid: {sorted(valid_tables)}",
        )
    tables = request.tables or list(valid_tables)

    if request.run_async:
        start_str = start.strftime("%Y-%m-%d")
        end_str = end.strftime("%Y-%m-%d")
        task_ids: dict[str, str] = {}
        for t in tables:
            ar = None
            if t == "bet_log_5min_rollup":
                ar = compute_bet_log_5min_rollup.apply_async(
                    kwargs={"date_from": start_str, "date_to": end_str}
                )
            elif t == "market_saturation":
                ar = compute_market_saturation_daily.apply_async(
                    kwargs={"date_from": start_str, "date_to": end_str}
                )
            elif t == "top_snapshots":
                ar = compute_top_snapshots.apply_async()
            elif t == "metrics_hourly":
                ar = compute_metrics_hourly.apply_async(
                    kwargs={"date_from": start_str, "date_to": end_str}
                )
            if ar and ar.id:
                task_ids[t] = ar.id
        await cache_delete_pattern("analytics:metrics_history:*")
        await cache_delete_pattern("analytics:radar_chart:*")
        return AnalyticsBackfillResponse(
            status="running",
            message=f"Backfill started for {len(tables)} table(s).",
            result={
                "tables": tables,
                "start_date": start_str,
                "end_date": end_str,
                "task_ids": task_ids,
            },
        )

    start_str = start.strftime("%Y-%m-%d")
    end_str = end.strftime("%Y-%m-%d")
    result = await asyncio.to_thread(
        _run_analytics_backfill_sync, start_str, end_str, tables
    )
    await cache_delete_pattern("analytics:metrics_history:*")
    await cache_delete_pattern("analytics:radar_chart:*")
    return AnalyticsBackfillResponse(
        status="completed",
        message="Backfill completed successfully",
        result=result,
    )
