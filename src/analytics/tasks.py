"""
Celery tasks for analytics rollups (no operation_stats / kpi_snapshot).
"""

import asyncio
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from typing import Any
from zoneinfo import ZoneInfo

from sqlalchemy import delete, func, select
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncSession

from src.core.logging import get_logger
from src.db.postgres.session import get_session_context_fresh, get_sync_session_context
from src.models.bet_log import BetLog
from src.models.bet_log_5min_rollup import BetLog5minRollup
from src.models.bonus_order import BonusOrder
from src.models.deposit_order import DepositOrder
from src.models.last_active_player import LastActivePlayer
from src.models.market_saturation_daily import MarketSaturationDaily
from src.models.metrics_history_hourly import MetricsHistoryHourly
from src.models.player import Player
from src.models.player_latest_city import PlayerLatestCity
from src.models.player_login_ip_log import PlayerLoginIpLog
from src.models.top_games_snapshot import TopGamesSnapshot
from src.models.top_players_snapshot import TopPlayersSnapshot
from src.models.top_providers_snapshot import TopProvidersSnapshot
from src.models.withdraw_order import WithdrawOrder

logger = get_logger(__name__)

from src.celery_app import app  # noqa: E402

MANILA_TZ = ZoneInfo("Asia/Manila")

PERIODS = ["1h", "3h", "today", "yesterday", "this_week", "last_week", "this_month", "last_month"]


def _get_time_range(period: str, tz: str = "UTC") -> tuple[datetime, datetime]:
    """Return (start, end) as UTC for a period; day boundaries use ``tz`` (default UTC)."""
    now = datetime.now(ZoneInfo(tz))
    today_start = now.replace(hour=0, minute=0, second=0, microsecond=0)

    match period:
        case "1h":
            start, end = now - timedelta(hours=1), now
        case "3h":
            start, end = now - timedelta(hours=3), now
        case "today":
            start, end = today_start, now
        case "yesterday":
            yesterday_start = today_start - timedelta(days=1)
            start, end = yesterday_start, today_start
        case "this_week":
            week_start = today_start - timedelta(days=now.weekday())
            start, end = week_start, now
        case "last_week":
            week_start = today_start - timedelta(days=now.weekday())
            last_week_start = week_start - timedelta(weeks=1)
            start, end = last_week_start, week_start
        case "this_month":
            month_start = today_start.replace(day=1)
            start, end = month_start, now
        case "last_month":
            month_start = today_start.replace(day=1)
            last_month_end = month_start - timedelta(days=1)
            last_month_start = last_month_end.replace(day=1)
            start, end = last_month_start, month_start
        case _:
            start, end = today_start, now

    return (
        start.astimezone(timezone.utc),
        end.astimezone(timezone.utc),
    )


def _get_time_range_manila(period: str) -> tuple[datetime, datetime]:
    return _get_time_range(period, tz="Asia/Manila")


def _days_in_range(date_from: str, date_to: str) -> list[str]:
    from datetime import datetime as dt

    start = dt.strptime(date_from, "%Y-%m-%d").date()
    end = dt.strptime(date_to, "%Y-%m-%d").date()
    dates = []
    d = start
    while d <= end:
        dates.append(d.strftime("%Y-%m-%d"))
        d += timedelta(days=1)
    return dates


def _yesterday_manila() -> tuple[datetime, datetime, str]:
    now = datetime.now(MANILA_TZ)
    yesterday = (now - timedelta(days=1)).replace(hour=0, minute=0, second=0, microsecond=0)
    day_end = yesterday + timedelta(days=1)
    day_str = yesterday.strftime("%Y-%m-%d")
    start_utc = yesterday.astimezone(ZoneInfo("UTC"))
    end_utc = day_end.astimezone(ZoneInfo("UTC"))
    return start_utc, end_utc, day_str


def _generate_hour_buckets(start_utc: datetime, end_utc: datetime) -> list[tuple[datetime, datetime]]:
    buckets = []
    current = start_utc.replace(minute=0, second=0, microsecond=0)
    while current < end_utc:
        bucket_end = current + timedelta(hours=1)
        buckets.append((current, bucket_end))
        current = bucket_end
    return buckets


def _run_async(coro):
    return asyncio.run(coro)


@app.task(name="src.analytics.tasks.compute_metrics_hourly", bind=True)
def compute_metrics_hourly(
    self: Any,
    date_from: str | None = None,
    date_to: str | None = None,
) -> dict[str, Any]:
    logger.info("Celery task: starting compute_metrics_hourly")

    async def _do() -> dict[str, Any]:
        now_utc = datetime.now(ZoneInfo("UTC"))
        if date_from and date_to:
            day_start = datetime.strptime(date_from, "%Y-%m-%d").replace(tzinfo=MANILA_TZ)
            day_end = datetime.strptime(date_to, "%Y-%m-%d").replace(tzinfo=MANILA_TZ) + timedelta(days=1)
            start_utc = day_start.astimezone(ZoneInfo("UTC"))
            end_utc = day_end.astimezone(ZoneInfo("UTC"))
        else:
            start_utc = (now_utc - timedelta(hours=48)).replace(minute=0, second=0, microsecond=0)
            end_utc = now_utc

        buckets = _generate_hour_buckets(start_utc, end_utc)
        if not buckets:
            return {"status": "ok", "upserted": 0}

        computed_at = datetime.now(ZoneInfo("UTC"))
        upserted = 0

        async with get_session_context_fresh() as session:
            bet_hour = func.date_trunc("hour", BetLog.bet_time).label("hr")
            bet_stmt = (
                select(
                    bet_hour,
                    func.coalesce(func.sum(BetLog.stake_amount), 0).label("stake_sum"),
                    func.coalesce(func.sum(BetLog.payout_amount), 0).label("payout_sum"),
                    func.count().label("bet_count"),
                    func.count(func.distinct(BetLog.player_account)).label("active_count"),
                )
                .where(BetLog.bet_time >= start_utc, BetLog.bet_time < end_utc)
                .group_by(bet_hour)
            )
            bet_rows = {r.hr: r for r in (await session.execute(bet_stmt)).all()}

            reg_hour = func.date_trunc("hour", Player.first_bet_time).label("hr")
            reg_stmt = (
                select(reg_hour, func.count().label("cnt"))
                .where(Player.first_bet_time >= start_utc, Player.first_bet_time < end_utc)
                .group_by(reg_hour)
            )
            reg_rows = {r.hr: int(r.cnt or 0) for r in (await session.execute(reg_stmt)).all()}

            online_hour = func.date_trunc("hour", LastActivePlayer.last_active_at).label("hr")
            online_stmt = (
                select(online_hour, func.count().label("cnt"))
                .where(
                    LastActivePlayer.last_active_at >= start_utc,
                    LastActivePlayer.last_active_at < end_utc,
                )
                .group_by(online_hour)
            )
            online_rows = {r.hr: int(r.cnt or 0) for r in (await session.execute(online_stmt)).all()}

            dep_hour = func.date_trunc("hour", DepositOrder.source_created_at).label("hr")
            dep_stmt = (
                select(
                    dep_hour,
                    func.coalesce(func.sum(DepositOrder.amount), 0).label("amount"),
                    func.count().label("count"),
                )
                .where(
                    DepositOrder.source_created_at >= start_utc,
                    DepositOrder.source_created_at < end_utc,
                    DepositOrder.source_created_at.isnot(None),
                    DepositOrder.order_stats == "success",
                )
                .group_by(dep_hour)
            )
            dep_rows = {r.hr: r for r in (await session.execute(dep_stmt)).all()}

            wd_hour = func.date_trunc("hour", WithdrawOrder.source_created_at).label("hr")
            wd_stmt = (
                select(
                    wd_hour,
                    func.coalesce(func.sum(WithdrawOrder.amount), 0).label("amount"),
                    func.count().label("count"),
                )
                .where(
                    WithdrawOrder.source_created_at >= start_utc,
                    WithdrawOrder.source_created_at < end_utc,
                    WithdrawOrder.source_created_at.isnot(None),
                    WithdrawOrder.order_stats == "success",
                )
                .group_by(wd_hour)
            )
            wd_rows = {r.hr: r for r in (await session.execute(wd_stmt)).all()}

            bonus_hour = func.date_trunc("hour", BonusOrder.source_created_at).label("hr")
            bonus_stmt = (
                select(
                    bonus_hour,
                    func.coalesce(func.sum(BonusOrder.amount), 0).label("amount"),
                    func.count().label("count"),
                )
                .where(
                    BonusOrder.source_created_at >= start_utc,
                    BonusOrder.source_created_at < end_utc,
                    BonusOrder.source_created_at.isnot(None),
                    BonusOrder.order_stats == "success",
                )
                .group_by(bonus_hour)
            )
            bonus_rows = {r.hr: r for r in (await session.execute(bonus_stmt)).all()}

            for hour_start, _ in buckets:
                b = bet_rows.get(hour_start)
                stake_sum = (b.stake_sum or Decimal("0")) if b else Decimal("0")
                payout_sum = (b.payout_sum or Decimal("0")) if b else Decimal("0")
                ggr = stake_sum - payout_sum

                d = dep_rows.get(hour_start)
                w = wd_rows.get(hour_start)
                bn = bonus_rows.get(hour_start)

                bonus_amt = (bn.amount or Decimal("0")) if bn else Decimal("0")

                row = {
                    "hour_bucket": hour_start,
                    "ggr": ggr,
                    "register_count": reg_rows.get(hour_start, 0),
                    "active_count": int(b.active_count or 0) if b else 0,
                    "online_count": online_rows.get(hour_start, 0),
                    "deposit_amount": (d.amount or Decimal("0")) if d else Decimal("0"),
                    "deposit_count": int(d.count or 0) if d else 0,
                    "withdrawal_amount": (w.amount or Decimal("0")) if w else Decimal("0"),
                    "withdrawal_count": int(w.count or 0) if w else 0,
                    "bonus_amount": bonus_amt,
                    "bonus_count": int(bn.count or 0) if bn else 0,
                    "bonus_deposit_amount": Decimal("0"),
                    "ngr": ggr - bonus_amt,
                    "total_stake_amount": stake_sum,
                    "total_payout_amount": payout_sum,
                    "total_bet_count": int(b.bet_count or 0) if b else 0,
                    "computed_at": computed_at,
                }
                stmt = insert(MetricsHistoryHourly).values(**row)
                stmt = stmt.on_conflict_do_update(
                    index_elements=["hour_bucket"],
                    set_={
                        "ggr": row["ggr"],
                        "register_count": row["register_count"],
                        "active_count": row["active_count"],
                        "online_count": row["online_count"],
                        "deposit_amount": row["deposit_amount"],
                        "deposit_count": row["deposit_count"],
                        "withdrawal_amount": row["withdrawal_amount"],
                        "withdrawal_count": row["withdrawal_count"],
                        "bonus_amount": row["bonus_amount"],
                        "bonus_count": row["bonus_count"],
                        "bonus_deposit_amount": row["bonus_deposit_amount"],
                        "ngr": row["ngr"],
                        "total_stake_amount": row["total_stake_amount"],
                        "total_payout_amount": row["total_payout_amount"],
                        "total_bet_count": row["total_bet_count"],
                        "computed_at": row["computed_at"],
                        "updated_at": computed_at,
                    },
                )
                await session.execute(stmt)
                upserted += 1

            await session.commit()

        return {"status": "ok", "upserted": upserted}

    try:
        result = _run_async(_do())
        logger.info(
            "compute_metrics_hourly completed upserted=%s",
            result.get("upserted", 0),
        )
        return result
    except Exception as e:
        logger.exception("compute_metrics_hourly failed: %s", e)
        raise


async def _refresh_player_latest_city(session: AsyncSession) -> None:
    subq = (
        select(
            PlayerLoginIpLog.account,
            PlayerLoginIpLog.city,
            PlayerLoginIpLog.login_at,
            func.row_number()
            .over(partition_by=PlayerLoginIpLog.account, order_by=PlayerLoginIpLog.login_at.desc())
            .label("rn"),
        )
        .where(PlayerLoginIpLog.login_at.isnot(None))
    )
    latest = select(subq.c.account, subq.c.city, subq.c.login_at).select_from(subq).where(
        subq.c.rn == 1
    )
    result = await session.execute(latest)
    rows = result.all()

    for r in rows:
        stmt = insert(PlayerLatestCity).values(
            account=r.account,
            city=r.city,
            last_login_at=r.login_at,
        )
        stmt = stmt.on_conflict_do_update(
            index_elements=["account"],
            set_={
                "city": r.city,
                "last_login_at": r.login_at,
                "updated_at": datetime.now(ZoneInfo("UTC")),
            },
        )
        await session.execute(stmt)


@app.task(name="src.analytics.tasks.compute_market_saturation_daily", bind=True)
def compute_market_saturation_daily(
    self: Any,
    date_from: str | None = None,
    date_to: str | None = None,
) -> dict[str, Any]:
    logger.info("Celery task: starting compute_market_saturation_daily")

    async def _do() -> dict[str, Any]:
        if date_from and date_to:
            days = _days_in_range(date_from, date_to)
        else:
            _, _, day_str = _yesterday_manila()
            days = [day_str]

        computed_at = datetime.now(ZoneInfo("UTC"))

        async with get_session_context_fresh() as session:
            await _refresh_player_latest_city(session)

            for day_str in days:
                day_start = datetime.strptime(day_str, "%Y-%m-%d").replace(
                    tzinfo=MANILA_TZ
                )
                day_end = day_start + timedelta(days=1)
                start_utc = day_start.astimezone(ZoneInfo("UTC"))
                end_utc = day_end.astimezone(ZoneInfo("UTC"))

                active_accounts_stmt = (
                    select(PlayerLoginIpLog.account)
                    .where(
                        PlayerLoginIpLog.login_at >= start_utc,
                        PlayerLoginIpLog.login_at < end_utc,
                        PlayerLoginIpLog.login_at.isnot(None),
                    )
                    .distinct()
                )
                active_result = await session.execute(active_accounts_stmt)
                active_accounts = {r.account for r in active_result.all()}

                registered_accounts_stmt = (
                    select(Player.account)
                    .where(
                        Player.first_bet_time >= start_utc,
                        Player.first_bet_time < end_utc,
                        Player.first_bet_time.isnot(None),
                    )
                    .distinct()
                )
                reg_result = await session.execute(registered_accounts_stmt)
                registered_accounts = {r.account for r in reg_result.all()}

                city_active: dict[str, int] = {}
                city_registered: dict[str, int] = {}

                for account in active_accounts:
                    city_stmt = select(PlayerLatestCity.city).where(
                        PlayerLatestCity.account == account
                    )
                    city_result = await session.execute(city_stmt)
                    city = city_result.scalar_one_or_none()
                    city_key = (city or "Unknown").strip() or "Unknown"
                    city_active[city_key] = city_active.get(city_key, 0) + 1

                for account in registered_accounts:
                    city_stmt = select(PlayerLatestCity.city).where(
                        PlayerLatestCity.account == account
                    )
                    city_result = await session.execute(city_stmt)
                    city = city_result.scalar_one_or_none()
                    city_key = (city or "Unknown").strip() or "Unknown"
                    city_registered[city_key] = city_registered.get(city_key, 0) + 1

                city_expr = func.coalesce(
                    func.nullif(func.trim(PlayerLatestCity.city), ""),
                    "Unknown",
                )
                login_count_stmt = (
                    select(city_expr.label("city_key"), func.count().label("cnt"))
                    .select_from(PlayerLoginIpLog)
                    .join(
                        PlayerLatestCity,
                        PlayerLoginIpLog.account == PlayerLatestCity.account,
                    )
                    .where(
                        PlayerLoginIpLog.login_at >= start_utc,
                        PlayerLoginIpLog.login_at < end_utc,
                        PlayerLoginIpLog.login_at.isnot(None),
                    )
                    .group_by(city_expr)
                )
                login_result = await session.execute(login_count_stmt)
                city_login_count: dict[str, int] = {}
                for r in login_result.all():
                    key = (r.city_key or "Unknown").strip() or "Unknown"
                    city_login_count[key] = r.cnt

                total_players_stmt = (
                    select(city_expr.label("city_key"), func.count().label("cnt"))
                    .select_from(PlayerLatestCity)
                    .group_by(city_expr)
                )
                total_result = await session.execute(total_players_stmt)
                city_total_players: dict[str, int] = {}
                for r in total_result.all():
                    key = (r.city_key or "Unknown").strip() or "Unknown"
                    city_total_players[key] = r.cnt

                all_cities = set(city_active.keys()) | set(city_registered.keys())
                for city in all_cities:
                    active = city_active.get(city, 0)
                    total_players = city_total_players.get(city, 0)
                    activity_rate = (
                        (active / total_players * 100.0)
                        if total_players > 0
                        else 0.0
                    )
                    row = {
                        "day": day_str,
                        "city": city,
                        "active_count": active,
                        "registered_count": city_registered.get(city, 0),
                        "login_count": city_login_count.get(city, 0),
                        "activity_rate_percentage": round(activity_rate, 2),
                        "computed_at": computed_at,
                    }
                    stmt = insert(MarketSaturationDaily).values(**row)
                    stmt = stmt.on_conflict_do_update(
                        index_elements=["day", "city"],
                        set_={
                            "active_count": row["active_count"],
                            "registered_count": row["registered_count"],
                            "login_count": row["login_count"],
                            "activity_rate_percentage": row["activity_rate_percentage"],
                            "computed_at": row["computed_at"],
                            "updated_at": computed_at,
                        },
                    )
                    await session.execute(stmt)

            await session.commit()

        return {
            "status": "ok",
            "days": len(days),
            "date_from": days[0] if days else None,
            "date_to": days[-1] if days else None,
        }

    try:
        result = _run_async(_do())
        logger.info(
            "compute_market_saturation_daily completed result=%s",
            result,
        )
        return result
    except Exception as e:
        logger.exception("compute_market_saturation_daily failed: %s", e)
        raise


def _last_complete_5min_window(now: datetime | None = None) -> datetime:
    t = now or datetime.now(ZoneInfo("UTC"))
    minute = t.minute
    floored = (minute // 5) * 5
    window_end = t.replace(minute=floored, second=0, microsecond=0)
    return window_end - timedelta(minutes=5)


def _compute_bet_log_5min_rollup_sync(
    date_from: str | None = None,
    date_to: str | None = None,
) -> dict[str, Any]:
    from src.db.duckdb_client import get_duckdb_postgres_connection, get_postgres_url

    pg_url = get_postgres_url()
    utc = ZoneInfo("UTC")

    with get_sync_session_context() as session:
        if date_from and date_to:
            start_dt = datetime.strptime(date_from, "%Y-%m-%d").replace(tzinfo=utc)
            end_dt = datetime.strptime(date_to, "%Y-%m-%d").replace(tzinfo=utc) + timedelta(days=1)
            window_start_min = start_dt
            window_start_max = end_dt - timedelta(minutes=5)
        else:
            result = session.execute(
                select(func.max(BetLog5minRollup.window_start)).select_from(BetLog5minRollup)
            )
            max_window = result.scalar_one_or_none()
            last_complete = _last_complete_5min_window()
            if max_window is None:
                window_start_min = datetime.now(utc) - timedelta(days=1)
            else:
                window_start_min = max_window + timedelta(minutes=5)
            window_start_max = last_complete
            if window_start_min > window_start_max:
                return {"status": "ok", "rows_upserted": 0, "message": "No new windows to process"}

        start_ts = window_start_min
        end_ts = window_start_max + timedelta(minutes=5)

    conn = get_duckdb_postgres_connection()
    try:
        sql = """
        SELECT
            date_trunc('hour', bet_time) + (floor(extract(minute from bet_time) / 5) * 5)::BIGINT * interval '1 minute' AS window_start,
            game_name,
            game_provider,
            player_account,
            SUM(stake_amount)::DECIMAL(18,2) AS stake_total,
            SUM(payout_amount)::DECIMAL(18,2) AS payout_total,
            COUNT(*)::INTEGER AS bet_count
        FROM postgres_scan(?, 'core', 'bet_logs')
        WHERE bet_time >= ? AND bet_time < ?
        GROUP BY 1, 2, 3, 4
        """
        result = conn.execute(sql, [pg_url, start_ts, end_ts])
        rows = result.fetchall()
    finally:
        conn.close()

    if not rows:
        return {"status": "ok", "rows_upserted": 0}

    rows_data = [
        {
            "window_start": r[0],
            "game_name": r[1] or "",
            "game_provider": r[2] or "",
            "player_account": r[3] or "",
            "stake_total": Decimal(str(r[4])) if r[4] is not None else Decimal("0"),
            "payout_total": Decimal(str(r[5])) if r[5] is not None else Decimal("0"),
            "bet_count": int(r[6]) if r[6] is not None else 0,
        }
        for r in rows
    ]

    batch_size = 1000
    now_utc = datetime.now(utc)
    with get_sync_session_context() as session:
        for i in range(0, len(rows_data), batch_size):
            batch = rows_data[i : i + batch_size]
            stmt = insert(BetLog5minRollup).values(batch)
            stmt = stmt.on_conflict_do_update(
                index_elements=["window_start", "game_name", "game_provider", "player_account"],
                set_={
                    "stake_total": stmt.excluded.stake_total,
                    "payout_total": stmt.excluded.payout_total,
                    "bet_count": stmt.excluded.bet_count,
                    "updated_at": now_utc,
                },
            )
            session.execute(stmt)
        session.commit()

    return {"status": "ok", "rows_upserted": len(rows)}


@app.task(
    name="src.analytics.tasks.compute_bet_log_5min_rollup",
    bind=True,
    time_limit=1800,
    soft_time_limit=1740,
)
def compute_bet_log_5min_rollup(
    self: Any,
    date_from: str | None = None,
    date_to: str | None = None,
) -> dict[str, Any]:
    logger.info("Celery task: starting compute_bet_log_5min_rollup")
    try:
        result = _compute_bet_log_5min_rollup_sync(date_from=date_from, date_to=date_to)
        logger.info(
            "compute_bet_log_5min_rollup completed result=%s",
            result,
        )
        return result
    except Exception as e:
        logger.exception("compute_bet_log_5min_rollup failed: %s", e)
        raise


TOP_SNAPSHOT_MAX_ROWS = 100


async def _compute_top_snapshots(session: AsyncSession) -> dict[str, int]:
    computed_at = datetime.now(ZoneInfo("UTC"))
    upserted = {"players": 0, "games": 0, "providers": 0}

    for period in PERIODS:
        start, end = _get_time_range_manila(period)
        start_utc = start.astimezone(ZoneInfo("UTC"))
        end_utc = end.astimezone(ZoneInfo("UTC"))

        players_stmt = (
            select(
                BetLog5minRollup.player_account,
                (func.sum(BetLog5minRollup.stake_total) - func.sum(BetLog5minRollup.payout_total)).label(
                    "net_winning"
                ),
            )
            .where(
                BetLog5minRollup.window_start >= start_utc,
                BetLog5minRollup.window_start < end_utc,
            )
            .group_by(BetLog5minRollup.player_account)
        )
        players_result = await session.execute(players_stmt)
        players_rows = players_result.all()
        net_map = {r.player_account: float(r.net_winning or 0) for r in players_rows}

        winning = [(acc, v) for acc, v in net_map.items() if v > 0]
        winning.sort(key=lambda x: -x[1])
        losing = [(acc, v) for acc, v in net_map.items() if v < 0]
        losing.sort(key=lambda x: x[1])

        for player_type, items in [("winning", winning[:TOP_SNAPSHOT_MAX_ROWS]), ("losing", losing[:TOP_SNAPSHOT_MAX_ROWS])]:
            await session.execute(
                delete(TopPlayersSnapshot).where(
                    TopPlayersSnapshot.period == period,
                    TopPlayersSnapshot.player_type == player_type,
                )
            )
            for rank, (acc, net) in enumerate(items, 1):
                row = {
                    "period": period,
                    "period_start_at": start_utc,
                    "period_end_at": end_utc,
                    "player_type": player_type,
                    "player_account": acc,
                    "net_winning": Decimal(str(net)),
                    "rank": rank,
                    "computed_at": computed_at,
                }
                stmt = insert(TopPlayersSnapshot).values(**row)
                await session.execute(stmt)
                upserted["players"] += 1

        games_stmt = (
            select(
                BetLog5minRollup.game_name,
                func.count(func.distinct(BetLog5minRollup.player_account)).label("player_count"),
                (func.sum(BetLog5minRollup.stake_total) - func.sum(BetLog5minRollup.payout_total)).label(
                    "net_winning"
                ),
            )
            .where(
                BetLog5minRollup.window_start >= start_utc,
                BetLog5minRollup.window_start < end_utc,
            )
            .group_by(BetLog5minRollup.game_name)
        )
        games_result = await session.execute(games_stmt)
        games_rows = games_result.all()
        sorted_games = sorted(
            games_rows,
            key=lambda r: (int(r.player_count or 0), -float(r.net_winning or 0)),
            reverse=True,
        )[:TOP_SNAPSHOT_MAX_ROWS]

        await session.execute(delete(TopGamesSnapshot).where(TopGamesSnapshot.period == period))
        for rank, r in enumerate(sorted_games, 1):
            row = {
                "period": period,
                "period_start_at": start_utc,
                "period_end_at": end_utc,
                "game_name": r.game_name or "Unknown",
                "player_count": int(r.player_count or 0),
                "net_winning": r.net_winning or Decimal("0"),
                "rank": rank,
                "computed_at": computed_at,
            }
            stmt = insert(TopGamesSnapshot).values(**row)
            await session.execute(stmt)
            upserted["games"] += 1

        providers_stmt = (
            select(
                BetLog5minRollup.game_provider,
                func.count(func.distinct(BetLog5minRollup.player_account)).label("player_count"),
                (func.sum(BetLog5minRollup.stake_total) - func.sum(BetLog5minRollup.payout_total)).label(
                    "net_winning"
                ),
            )
            .where(
                BetLog5minRollup.window_start >= start_utc,
                BetLog5minRollup.window_start < end_utc,
            )
            .group_by(BetLog5minRollup.game_provider)
        )
        providers_result = await session.execute(providers_stmt)
        providers_rows = providers_result.all()
        sorted_providers = sorted(
            providers_rows,
            key=lambda r: (int(r.player_count or 0), -float(r.net_winning or 0)),
            reverse=True,
        )[:TOP_SNAPSHOT_MAX_ROWS]

        await session.execute(delete(TopProvidersSnapshot).where(TopProvidersSnapshot.period == period))
        for rank, r in enumerate(sorted_providers, 1):
            row = {
                "period": period,
                "period_start_at": start_utc,
                "period_end_at": end_utc,
                "provider": r.game_provider or "Unknown",
                "player_count": int(r.player_count or 0),
                "net_winning": r.net_winning or Decimal("0"),
                "rank": rank,
                "computed_at": computed_at,
            }
            stmt = insert(TopProvidersSnapshot).values(**row)
            await session.execute(stmt)
            upserted["providers"] += 1

    return upserted


@app.task(name="src.analytics.tasks.compute_top_snapshots", bind=True)
def compute_top_snapshots(self: Any) -> dict[str, Any]:
    logger.info("Celery task: starting compute_top_snapshots")

    async def _do() -> dict[str, Any]:
        async with get_session_context_fresh() as session:
            upserted = await _compute_top_snapshots(session)
            await session.commit()
            return {"status": "ok", "upserted": upserted}

    try:
        result = _run_async(_do())
        logger.info(
            "compute_top_snapshots completed upserted=%s",
            result.get("upserted", {}),
        )
        return result
    except Exception as e:
        logger.exception("compute_top_snapshots failed: %s", e)
        raise
