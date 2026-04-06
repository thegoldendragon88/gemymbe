"""
Flagged graph aggregation service.

Provides time-series data for the "Flagged Accounts, IP and Bank Card" dashboard graph.
Returns intervals (5min/15min/hourly/daily/weekly) with counts for:
- Accounts: distinct player accounts from detected_betlogs
- IP Addresses: player_login_ip_logs where account in detected_players (from detected_betlogs)
- Last Login Detected: last_login_players where player in detected_players
- Pending Withdrawal Count: withdraw_orders where player_account in detected_players, order_stats=pending
- Bank Cards: player_bank_cards where player_account in detected_players

Correlation rule: detected_players = players from detected_betlogs (player_1, player_2)
filtered by bet_time within the selected time range.
"""

from datetime import datetime, timezone, timedelta

from sqlalchemy import func, select, text, union_all
from sqlalchemy.ext.asyncio import AsyncSession

from src.fraud.game_exceptions import get_exempt_game_names
from src.models.detected_bet_log import DetectedBetLog
from src.models.last_login_player import LastLoginPlayer
from src.models.player import Player
from src.models.player_bank_card import PlayerBankCard
from src.models.player_login_ip_log import PlayerLoginIpLog
from src.models.withdraw_order import WithdrawOrder
from src.schemas.detected_bet_log import (
    FlaggedGraphInterval,
    FlaggedGraphResponse,
    TimePeriod,
)

INTERVAL_5MIN = "5min"
INTERVAL_15MIN = "15min"
INTERVAL_HOUR = "hour"
INTERVAL_DAY = "day"
INTERVAL_WEEK = "week"


def _resolve_interval(
    time_range_used: str | None,
    start_time: datetime,
    end_time: datetime,
) -> str:
    if time_range_used == "1hr":
        return INTERVAL_5MIN
    if time_range_used == "3hr":
        return INTERVAL_15MIN
    if time_range_used in ("today", "yesterday"):
        return INTERVAL_HOUR
    if time_range_used in ("this_week", "last_week", "this_month", "last_month"):
        return INTERVAL_DAY
    if time_range_used == "custom":
        delta = end_time - start_time
        if delta.days > 60:
            return INTERVAL_WEEK
        return INTERVAL_DAY
    return INTERVAL_HOUR


def _generate_buckets(
    start_time: datetime,
    end_time: datetime,
    interval_type: str,
) -> list[datetime]:
    buckets: list[datetime] = []
    if interval_type == INTERVAL_5MIN:
        current = start_time.replace(
            minute=(start_time.minute // 5) * 5, second=0, microsecond=0
        )
        if current.tzinfo is None:
            current = current.replace(tzinfo=timezone.utc)
        while current <= end_time and len(buckets) < 12:
            buckets.append(current)
            current += timedelta(minutes=5)
    elif interval_type == INTERVAL_15MIN:
        current = start_time.replace(
            minute=(start_time.minute // 15) * 15, second=0, microsecond=0
        )
        if current.tzinfo is None:
            current = current.replace(tzinfo=timezone.utc)
        while current <= end_time and len(buckets) < 12:
            buckets.append(current)
            current += timedelta(minutes=15)
    elif interval_type == INTERVAL_HOUR:
        current = start_time.replace(minute=0, second=0, microsecond=0)
        if current.tzinfo is None:
            current = current.replace(tzinfo=timezone.utc)
        while current <= end_time:
            buckets.append(current)
            current += timedelta(hours=1)
    elif interval_type == INTERVAL_DAY:
        current = start_time.replace(hour=0, minute=0, second=0, microsecond=0)
        if current.tzinfo is None:
            current = current.replace(tzinfo=timezone.utc)
        count = 0
        while current <= end_time and count < 60:
            buckets.append(current)
            current += timedelta(days=1)
            count += 1
    elif interval_type == INTERVAL_WEEK:
        current = start_time.replace(hour=0, minute=0, second=0, microsecond=0)
        if current.tzinfo is None:
            current = current.replace(tzinfo=timezone.utc)
        current = current - timedelta(days=current.weekday())
        while current <= end_time:
            buckets.append(current)
            current += timedelta(weeks=1)
    else:
        current = start_time.replace(minute=0, second=0, microsecond=0)
        if current.tzinfo is None:
            current = current.replace(tzinfo=timezone.utc)
        while current <= end_time:
            buckets.append(current)
            current += timedelta(hours=1)

    if not buckets:
        buckets = [start_time.replace(tzinfo=timezone.utc) if start_time.tzinfo is None else start_time]
    return buckets


def _trunc_label(interval_type: str) -> str:
    """PostgreSQL date_trunc first arg."""
    if interval_type == INTERVAL_5MIN:
        return "5min"
    if interval_type == INTERVAL_15MIN:
        return "15min"
    if interval_type == INTERVAL_HOUR:
        return "hour"
    if interval_type == INTERVAL_DAY:
        return "day"
    if interval_type == INTERVAL_WEEK:
        return "week"
    return "hour"


async def get_flagged_graph_data(
    session: AsyncSession,
    start_time: datetime,
    end_time: datetime,
    time_range_used: str | None = None,
) -> FlaggedGraphResponse:
    """
    Compute time-series data for flagged accounts graph.

    detected_players = players from detected_betlogs (player_1, player_2)
    where bet_time in range. All intervals in range are included; missing data returns 0.
    """
    exempt = await get_exempt_game_names(session)
    interval_type = _resolve_interval(time_range_used, start_time, end_time)
    buckets = _generate_buckets(start_time, end_time, interval_type)

    p1_q = (
        select(DetectedBetLog.player_1.label("account"))
        .where(DetectedBetLog.bet_time >= start_time)
        .where(DetectedBetLog.bet_time <= end_time)
    )
    p2_q = (
        select(DetectedBetLog.player_2.label("account"))
        .where(DetectedBetLog.bet_time >= start_time)
        .where(DetectedBetLog.bet_time <= end_time)
    )
    if exempt:
        p1_q = p1_q.where(DetectedBetLog.game_name.notin_(exempt))
        p2_q = p2_q.where(DetectedBetLog.game_name.notin_(exempt))
    dp_union = union_all(p1_q, p2_q).subquery()
    dp_subq = select(dp_union.c.account).distinct()

    trunc = _trunc_label(interval_type)
    use_custom_trunc = interval_type in (INTERVAL_5MIN, INTERVAL_15MIN)
    min_div = 5 if interval_type == INTERVAL_5MIN else 15

    # --- Accounts ---
    if use_custom_trunc:
        p1_acc = select(
            text(
                f"(date_trunc('hour', core.detected_betlogs.bet_time) + "
                f"(floor(extract(minute from core.detected_betlogs.bet_time) / {min_div}) * {min_div}) "
                f"* interval '1 minute')"
            ).label("bucket"),
            DetectedBetLog.player_1.label("player"),
        ).where(
            DetectedBetLog.bet_time >= start_time,
            DetectedBetLog.bet_time <= end_time,
        )
        p2_acc = select(
            text(
                f"(date_trunc('hour', core.detected_betlogs.bet_time) + "
                f"(floor(extract(minute from core.detected_betlogs.bet_time) / {min_div}) * {min_div}) "
                f"* interval '1 minute')"
            ).label("bucket"),
            DetectedBetLog.player_2.label("player"),
        ).where(
            DetectedBetLog.bet_time >= start_time,
            DetectedBetLog.bet_time <= end_time,
        )
        if exempt:
            p1_acc = p1_acc.where(DetectedBetLog.game_name.notin_(exempt))
            p2_acc = p2_acc.where(DetectedBetLog.game_name.notin_(exempt))
    else:
        p1_acc = (
            select(
                func.date_trunc(trunc, DetectedBetLog.bet_time).label("bucket"),
                DetectedBetLog.player_1.label("player"),
            )
            .where(DetectedBetLog.bet_time >= start_time)
            .where(DetectedBetLog.bet_time <= end_time)
        )
        p2_acc = (
            select(
                func.date_trunc(trunc, DetectedBetLog.bet_time).label("bucket"),
                DetectedBetLog.player_2.label("player"),
            )
            .where(DetectedBetLog.bet_time >= start_time)
            .where(DetectedBetLog.bet_time <= end_time)
        )
        if exempt:
            p1_acc = p1_acc.where(DetectedBetLog.game_name.notin_(exempt))
            p2_acc = p2_acc.where(DetectedBetLog.game_name.notin_(exempt))
    union_acc = union_all(p1_acc, p2_acc).subquery()
    accounts_q = (
        select(union_acc.c.bucket, func.count(func.distinct(union_acc.c.player)).label("cnt"))
        .group_by(union_acc.c.bucket)
    )
    accounts_result = await session.execute(accounts_q)
    accounts_by_bucket: dict[datetime, int] = {}
    for row in accounts_result:
        bucket = row.bucket
        if bucket.tzinfo is None:
            bucket = bucket.replace(tzinfo=timezone.utc)
        accounts_by_bucket[bucket] = row.cnt or 0

    # --- IP Addresses ---
    if use_custom_trunc:
        ip_bucket = text(
            f"(date_trunc('hour', core.player_login_ip_logs.login_at) + "
            f"(floor(extract(minute from core.player_login_ip_logs.login_at) / {min_div}) * {min_div}) "
            f"* interval '1 minute')"
        ).label("bucket")
    else:
        ip_bucket = func.date_trunc(trunc, PlayerLoginIpLog.login_at).label("bucket")
    ip_subq = (
        select(ip_bucket)
        .select_from(PlayerLoginIpLog)
        .where(
            PlayerLoginIpLog.account.in_(dp_subq),
            PlayerLoginIpLog.login_at.isnot(None),
            PlayerLoginIpLog.login_at >= start_time,
            PlayerLoginIpLog.login_at <= end_time,
        )
    ).subquery()
    ip_q = select(ip_subq.c.bucket, func.count().label("cnt")).group_by(ip_subq.c.bucket)
    ip_result = await session.execute(ip_q)
    ip_by_bucket: dict[datetime, int] = {}
    for row in ip_result:
        bucket = row.bucket
        if bucket.tzinfo is None:
            bucket = bucket.replace(tzinfo=timezone.utc)
        ip_by_bucket[bucket] = row.cnt or 0

    # --- Last Login Detected ---
    if use_custom_trunc:
        llp_bucket = text(
            f"(date_trunc('hour', analytics.last_login_players.current_sign_in_at) + "
            f"(floor(extract(minute from analytics.last_login_players.current_sign_in_at) / {min_div}) * {min_div}) "
            f"* interval '1 minute')"
        ).label("bucket")
    else:
        llp_bucket = func.date_trunc(
            trunc, LastLoginPlayer.current_sign_in_at
        ).label("bucket")
    llp_subq = (
        select(llp_bucket)
        .select_from(LastLoginPlayer)
        .join(Player, LastLoginPlayer.player_id == Player.player_id)
        .where(
            Player.account.in_(dp_subq),
            LastLoginPlayer.current_sign_in_at >= start_time,
            LastLoginPlayer.current_sign_in_at <= end_time,
        )
    ).subquery()
    llp_q = select(llp_subq.c.bucket, func.count().label("cnt")).group_by(llp_subq.c.bucket)
    llp_result = await session.execute(llp_q)
    llp_by_bucket: dict[datetime, int] = {}
    for row in llp_result:
        bucket = row.bucket
        if bucket.tzinfo is None:
            bucket = bucket.replace(tzinfo=timezone.utc)
        llp_by_bucket[bucket] = row.cnt or 0

    # --- Pending Withdrawal Count ---
    if use_custom_trunc:
        wo_subq = (
            select(
                text(
                    f"(date_trunc('hour', core.withdraw_orders.source_created_at) + "
                    f"(floor(extract(minute from core.withdraw_orders.source_created_at) / {min_div}) * {min_div}) "
                    f"* interval '1 minute')"
                ).label("bucket")
            )
            .select_from(WithdrawOrder)
            .where(
                WithdrawOrder.player_account.in_(dp_subq),
                WithdrawOrder.order_stats == "pending",
                WithdrawOrder.source_created_at.isnot(None),
                WithdrawOrder.source_created_at >= start_time,
                WithdrawOrder.source_created_at <= end_time,
            )
        )
    else:
        wo_subq = (
            select(
                func.date_trunc(trunc, WithdrawOrder.source_created_at).label("bucket")
            )
            .select_from(WithdrawOrder)
            .where(
                WithdrawOrder.player_account.in_(dp_subq),
                WithdrawOrder.order_stats == "pending",
                WithdrawOrder.source_created_at.isnot(None),
                WithdrawOrder.source_created_at >= start_time,
                WithdrawOrder.source_created_at <= end_time,
            )
        )
    wo_subq = wo_subq.subquery()
    wo_q = select(wo_subq.c.bucket, func.count().label("cnt")).group_by(wo_subq.c.bucket)
    wo_result = await session.execute(wo_q)
    wo_by_bucket: dict[datetime, int] = {}
    for row in wo_result:
        bucket = row.bucket
        if bucket.tzinfo is None:
            bucket = bucket.replace(tzinfo=timezone.utc)
        wo_by_bucket[bucket] = row.cnt or 0

    # --- Bank Cards ---
    if use_custom_trunc:
        pbc_subq = (
            select(
                text(
                    f"(date_trunc('hour', core.player_bank_cards.bank_card_created_at) + "
                    f"(floor(extract(minute from core.player_bank_cards.bank_card_created_at) / {min_div}) * {min_div}) "
                    f"* interval '1 minute')"
                ).label("bucket")
            )
            .select_from(PlayerBankCard)
            .where(
                PlayerBankCard.player_account.in_(dp_subq),
                PlayerBankCard.bank_card_created_at.isnot(None),
                PlayerBankCard.bank_card_created_at >= start_time,
                PlayerBankCard.bank_card_created_at <= end_time,
            )
        )
    else:
        pbc_subq = (
            select(
                func.date_trunc(trunc, PlayerBankCard.bank_card_created_at).label("bucket")
            )
            .select_from(PlayerBankCard)
            .where(
                PlayerBankCard.player_account.in_(dp_subq),
                PlayerBankCard.bank_card_created_at.isnot(None),
                PlayerBankCard.bank_card_created_at >= start_time,
                PlayerBankCard.bank_card_created_at <= end_time,
            )
        )
    pbc_subq = pbc_subq.subquery()
    pbc_q = select(pbc_subq.c.bucket, func.count().label("cnt")).group_by(pbc_subq.c.bucket)
    pbc_result = await session.execute(pbc_q)
    pbc_by_bucket: dict[datetime, int] = {}
    for row in pbc_result:
        bucket = row.bucket
        if bucket.tzinfo is None:
            bucket = bucket.replace(tzinfo=timezone.utc)
        pbc_by_bucket[bucket] = row.cnt or 0

    # Merge into intervals
    intervals: list[FlaggedGraphInterval] = []
    for bucket in buckets:
        bucket_utc = (
            bucket.replace(tzinfo=timezone.utc)
            if bucket.tzinfo is None
            else bucket
        )
        intervals.append(
            FlaggedGraphInterval(
                timestamp=bucket_utc,
                accounts=accounts_by_bucket.get(bucket_utc, 0),
                ip_addresses=ip_by_bucket.get(bucket_utc, 0),
                last_login_detected=llp_by_bucket.get(bucket_utc, 0),
                pending_withdrawal_count=wo_by_bucket.get(bucket_utc, 0),
                bank_cards=pbc_by_bucket.get(bucket_utc, 0),
            )
        )

    return FlaggedGraphResponse(
        time_period=TimePeriod(
            start=start_time,
            end=end_time,
            time_range=time_range_used,
        ),
        intervals=intervals,
    )


def get_interval_type_for_cache(
    time_range_used: str | None,
    start_time: datetime,
    end_time: datetime,
) -> str:
    """Return interval type for cache key."""
    return _resolve_interval(time_range_used, start_time, end_time)
