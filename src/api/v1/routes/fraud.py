"""Fraud detection API routes — full parity with golden-empire-be."""

from datetime import datetime, timedelta, timezone
from decimal import Decimal
from typing import TYPE_CHECKING, Annotated

from fastapi import APIRouter, BackgroundTasks, Depends, HTTPException, Query
from sqlalchemy import func, or_, select, update, union_all
from sqlalchemy.ext.asyncio import AsyncSession

from src.api.deps import verify_api_key
from src.core.config import settings
from src.core.logging import get_logger
from src.db.postgres.session import get_async_session
from src.db.redis.cache import cache_get, cache_set
from src.fraud.constants import BET_AMOUNT_THRESHOLD, BLACKLISTED_LABEL, LEVEL_LABELS
from src.fraud.description import build_description_context
from src.fraud.flagged_graph_service import (
    get_flagged_graph_data,
    get_interval_type_for_cache,
)
from src.fraud.game_exceptions import get_exempt_game_names
from src.fraud.openai_service import generate_cross_betting_description
from src.fraud.scheduler import get_fraud_scheduler_status, trigger_fraud_detection_now
from src.fraud.service import get_fraud_service
from src.fraud.tasks import scan_all_fraud
from src.fraud.utils import get_time_range
from src.models.deposit_order import DepositOrder
from src.models.detected_bet_log import DetectedBetLog
from src.models.detected_player import DetectedPlayer
from src.models.withdraw_order import WithdrawOrder
from src.schemas.detected_bet_log import (
    BlacklistToggleRequest,
    DetectedBetLogListResponse,
    DetectedBetLogResponse,
    DetectedGameItem,
    DetectedGamesResponse,
    DetectedPlayerListResponse,
    DetectedPlayerResponse,
    DetectionLevelEnum,
    Findings,
    FlaggedChannelItem,
    FlaggedDepositChannelsResponse,
    FlaggedGraphResponse,
    FlaggedPlayerDetail,
    FlaggedPlayerDetailsListResponse,
    FlaggedPlayerDetailsResponse,
    FlaggedTransaction,
    FraudStatsResponse,
    LevelBreakdown,
    MetricValue,
    RedirectInfo,
    RiskAssessment,
    RiskLevelEnum,
    RuleConditions,
    SummaryMetrics,
    TimePeriod,
    TimeRangePreset,
    TokenUsage,
    WithdrawalTransactionItem,
    WithdrawalTransactionsResponse,
)

if TYPE_CHECKING:
    from src.fraud.service import FraudDetectionService

logger = get_logger(__name__)

router = APIRouter(prefix="/fraud", tags=["Fraud Detection"])


# =============================================================================
# Helpers
# =============================================================================


def _resolve_aggregate_time_range(
    time_range: TimeRangePreset | None,
    date_from: str | None,
    date_to: str | None,
    default_preset: TimeRangePreset = TimeRangePreset.LAST_MONTH,
) -> tuple[datetime, datetime, str | None]:
    now = datetime.now(timezone.utc)
    start_time: datetime | None = None
    end_time: datetime = now
    time_range_used: str | None = time_range.value if time_range else None

    if time_range and time_range != TimeRangePreset.CUSTOM:
        start_time, end_time = get_time_range(time_range)
        if start_time is None:
            start_time = datetime(2020, 1, 1, tzinfo=timezone.utc)
    if time_range == TimeRangePreset.CUSTOM or date_from or date_to:
        if date_from:
            start_time = datetime.strptime(date_from, "%Y-%m-%d").replace(
                tzinfo=timezone.utc
            )
        if date_to:
            end_time = datetime.strptime(date_to, "%Y-%m-%d").replace(
                hour=23, minute=59, second=59, microsecond=999999,
                tzinfo=timezone.utc,
            )
    if start_time is None and (time_range is None or time_range == TimeRangePreset.CUSTOM):
        start_time, end_time = get_time_range(default_preset)
        if start_time is None:
            start_time = datetime(2020, 1, 1, tzinfo=timezone.utc)
        time_range_used = default_preset.value

    return start_time, end_time, time_range_used


def _cache_key(detection_id: str) -> str:
    return f"fraud:description:{detection_id}"


async def _build_detection_response(
    session: AsyncSession,
    detection: DetectedBetLog,
    dp_map: dict[str, DetectedPlayer],
) -> FlaggedPlayerDetailsResponse:
    detection_id = detection.detection_id
    dp1 = dp_map.get(detection.player_1)
    dp2 = dp_map.get(detection.player_2)

    cache_key = _cache_key(detection_id)
    cached = await cache_get(cache_key)
    if cached and isinstance(cached, dict) and cached.get("description") and cached.get("token_usage"):
        description = cached["description"]
        token_usage = cached["token_usage"]
    elif detection.description and detection.token_usage:
        description = detection.description
        token_usage = detection.token_usage
        await cache_set(
            cache_key,
            {"description": description, "token_usage": token_usage},
            ttl=settings.fraud_description_cache_ttl,
        )
    else:
        context = build_description_context(detection, dp1, dp2)
        description, token_usage = await generate_cross_betting_description(context)
        stmt = (
            update(DetectedBetLog)
            .where(DetectedBetLog.detection_id == detection_id)
            .values(
                description=description,
                description_generated_at=datetime.now(timezone.utc),
                token_usage=token_usage,
            )
        )
        await session.execute(stmt)
        await session.commit()
        await cache_set(
            cache_key,
            {"description": description, "token_usage": token_usage},
            ttl=settings.fraud_description_cache_ttl,
        )

    if isinstance(token_usage, dict):
        token_usage_model = TokenUsage(**token_usage)
    else:
        token_usage_model = TokenUsage(
            input_tokens=getattr(token_usage, "input_tokens", 0),
            output_tokens=getattr(token_usage, "output_tokens", 0),
            total_tokens=getattr(token_usage, "total_tokens", 0),
            model=getattr(token_usage, "model", ""),
        )

    fraud_level = dp1.detection_level if dp1 else (dp2.detection_level if dp2 else 1)
    stake_above = detection.stake_amount >= Decimal(BET_AMOUNT_THRESHOLD)
    stake_threshold_str = ">= 2000" if stake_above else "< 2000"
    bonus_used = (dp1 and dp1.has_bonus_orders) or (dp2 and dp2.has_bonus_orders)
    p1_pending = dp1 and dp1.pending_withdrawal_amount and dp1.pending_withdrawal_amount > 0
    p2_pending = dp2 and dp2.pending_withdrawal_amount and dp2.pending_withdrawal_amount > 0
    shared_ip = (dp1 and dp1.ip_shared_with_detected) or (dp2 and dp2.ip_shared_with_detected)

    table_id = detection.match_id or "N/A"
    bet_time_str = (
        detection.bet_time.isoformat()
        if detection.bet_time.tzinfo
        else detection.bet_time.strftime("%Y-%m-%dT%H:%M:%S")
    )

    def _make_player(u: str, dp: DetectedPlayer | None, pending: bool) -> FlaggedPlayerDetail:
        return FlaggedPlayerDetail(
            username=u,
            game=detection.game_name,
            table=table_id,
            stake_amount=detection.stake_amount,
            bet_time=bet_time_str,
            bonus_used=dp.has_bonus_orders if dp else False,
            pending_withdrawal=pending,
            ip_shared=dp.ip_shared_with_detected if dp else False,
        )

    players = [
        _make_player(detection.player_1, dp1, bool(p1_pending)),
        _make_player(detection.player_2, dp2, bool(p2_pending)),
    ]

    risk_percentage = fraud_level * 20
    confidence_base = 60
    if shared_ip:
        confidence_base += 20
    if bonus_used:
        confidence_base += 10
    if p1_pending or p2_pending:
        confidence_base += 5
    confidence_percentage = min(95, confidence_base)

    fraud_type = "xbet_pattern"
    if detection.detection_rule:
        fraud_type = detection.detection_rule.replace(" ", "_")

    return FlaggedPlayerDetailsResponse(
        detection_id=detection_id,
        fraud_level=fraud_level,
        fraud_type=fraud_type,
        risk_percentage=risk_percentage,
        confidence_percentage=confidence_percentage,
        description=description,
        rule_conditions=RuleConditions(
            identical_stake=True,
            same_game=True,
            same_table=bool(detection.match_id),
            same_timestamp=True,
            shared_ip=shared_ip,
            bonus_used=bonus_used,
            pending_withdrawal=bool(p1_pending or p2_pending),
            stake_threshold=stake_threshold_str,
        ),
        findings=Findings(
            game=detection.game_name,
            table=table_id,
            stake_amount=detection.stake_amount,
            bet_time=bet_time_str,
            players_involved=2,
        ),
        players=players,
        token_usage=token_usage_model,
        redirect=RedirectInfo(
            button_label="View Detected Betlog",
            url=f"/betlogs?detection_id={detection_id}",
        ),
    )


async def _run_scan_task(
    service: "FraudDetectionService",
    start_date: datetime | None,
    end_date: datetime | None,
    chunk_hours: float,
) -> None:
    try:
        result = await service.scan_all(
            start_date=start_date,
            end_date=end_date,
            chunk_hours=chunk_hours,
        )
        logger.info(
            "Background fraud scan completed",
            total=result.total,
            detected=result.inserted,
            skipped=result.skipped,
            failed=result.failed,
        )
    except Exception as e:
        logger.error("Background fraud scan failed", error=str(e))


# =============================================================================
# 1. GET /detections
# =============================================================================


@router.get("/detections", response_model=DetectedBetLogListResponse)
async def list_detected_fraud(
    _api_key: Annotated[str, Depends(verify_api_key)],
    page: Annotated[int, Query(ge=1, description="Page number")] = 1,
    page_size: Annotated[int, Query(ge=1, le=100, description="Records per page")] = 50,
    time_range: Annotated[TimeRangePreset | None, Query()] = None,
    date_from: Annotated[datetime | None, Query()] = None,
    date_to: Annotated[datetime | None, Query()] = None,
    player_account: Annotated[str | None, Query(max_length=100)] = None,
    game_category: Annotated[str | None, Query(max_length=100)] = None,
    game_provider: Annotated[str | None, Query(max_length=100)] = None,
    detection_level: Annotated[int | None, Query(ge=1, le=5)] = None,
    risk_level: Annotated[RiskLevelEnum | None, Query()] = None,
    order_by: Annotated[
        str,
        Query(pattern="^(detected_at|bet_time|stake_amount)$"),
    ] = "detected_at",
    order_dir: Annotated[str, Query(pattern="^(asc|desc)$")] = "desc",
    session: AsyncSession = Depends(get_async_session),
):
    try:
        exempt = await get_exempt_game_names(session)
        query = select(DetectedBetLog)
        if exempt:
            query = query.where(DetectedBetLog.game_name.notin_(exempt))

        if time_range:
            if time_range == TimeRangePreset.CUSTOM:
                if date_from:
                    query = query.where(DetectedBetLog.bet_time >= date_from)
                if date_to:
                    query = query.where(DetectedBetLog.bet_time <= date_to)
            else:
                start, end = get_time_range(time_range)
                if start:
                    query = query.where(DetectedBetLog.bet_time >= start)
                if end:
                    query = query.where(DetectedBetLog.bet_time <= end)

        if player_account:
            query = query.where(
                or_(
                    DetectedBetLog.player_1 == player_account,
                    DetectedBetLog.player_2 == player_account,
                )
            )
        if game_category:
            query = query.where(DetectedBetLog.game_category == game_category)
        if game_provider:
            query = query.where(DetectedBetLog.game_provider == game_provider)

        if detection_level is not None or risk_level is not None:
            dp_query = select(DetectedPlayer.player_account)
            if detection_level is not None:
                dp_query = dp_query.where(DetectedPlayer.detection_level == detection_level)
            if risk_level is not None:
                dp_query = dp_query.where(DetectedPlayer.risk_level == risk_level.value)
            matching_accounts = dp_query.subquery()
            query = query.where(
                or_(
                    DetectedBetLog.player_1.in_(select(matching_accounts.c.player_account)),
                    DetectedBetLog.player_2.in_(select(matching_accounts.c.player_account)),
                )
            )

        count_query = select(func.count()).select_from(query.subquery())
        total = await session.scalar(count_query) or 0

        order_column = getattr(DetectedBetLog, order_by)
        if order_dir == "desc":
            query = query.order_by(order_column.desc())
        else:
            query = query.order_by(order_column.asc())

        offset = (page - 1) * page_size
        query = query.offset(offset).limit(page_size)

        result = await session.execute(query)
        items = result.scalars().all()
        total_pages = (total + page_size - 1) // page_size if total > 0 else 0

        return DetectedBetLogListResponse(
            items=[DetectedBetLogResponse.model_validate(item) for item in items],
            total=total,
            page=page,
            page_size=page_size,
            total_pages=total_pages,
        )
    except Exception as e:
        logger.error("Failed to list detections", error=str(e))
        raise HTTPException(status_code=500, detail=f"Failed to list detections: {e}")


# =============================================================================
# 2. GET /detections/{detection_id}
# =============================================================================


@router.get("/detections/{detection_id}", response_model=DetectedBetLogResponse)
async def get_detection_detail(
    _api_key: Annotated[str, Depends(verify_api_key)],
    detection_id: str,
    session: AsyncSession = Depends(get_async_session),
):
    try:
        exempt = await get_exempt_game_names(session)
        query = select(DetectedBetLog).where(DetectedBetLog.detection_id == detection_id)
        if exempt:
            query = query.where(DetectedBetLog.game_name.notin_(exempt))
        result = await session.execute(query)
        detection = result.scalar_one_or_none()

        if not detection:
            raise HTTPException(status_code=404, detail=f"Detection not found: {detection_id}")

        return DetectedBetLogResponse.model_validate(detection)
    except HTTPException:
        raise
    except Exception as e:
        logger.error("Failed to get detection detail", error=str(e))
        raise HTTPException(status_code=500, detail=f"Failed to get detection: {e}")


# =============================================================================
# 3. GET /players/{player_account}/details
# =============================================================================


@router.get(
    "/players/{player_account}/details",
    response_model=FlaggedPlayerDetailsListResponse,
)
async def get_flagged_player_details(
    _api_key: Annotated[str, Depends(verify_api_key)],
    player_account: str,
    session: AsyncSession = Depends(get_async_session),
):
    try:
        exempt = await get_exempt_game_names(session)
        query = select(DetectedBetLog).where(
            or_(
                DetectedBetLog.player_1 == player_account,
                DetectedBetLog.player_2 == player_account,
            )
        )
        if exempt:
            query = query.where(DetectedBetLog.game_name.notin_(exempt))
        result = await session.execute(query)
        detections = result.scalars().all()

        if not detections:
            raise HTTPException(
                status_code=404,
                detail=f"No cross-bet detections found for player: {player_account}",
            )

        accounts: set[str] = set()
        for d in detections:
            accounts.add(d.player_1)
            accounts.add(d.player_2)

        dp_query = select(DetectedPlayer).where(
            DetectedPlayer.player_account.in_(list(accounts))
        )
        dp_result = await session.execute(dp_query)
        dp_map = {dp.player_account: dp for dp in dp_result.scalars().all()}

        responses = []
        for detection in detections:
            resp = await _build_detection_response(session, detection, dp_map)
            responses.append(resp)

        return FlaggedPlayerDetailsListResponse(
            player_account=player_account,
            detections=responses,
        )
    except HTTPException:
        raise
    except Exception as e:
        logger.error("Failed to get flagged player details", error=str(e))
        raise HTTPException(status_code=500, detail=f"Failed to get flagged player details: {e}")


# =============================================================================
# 4. GET /stats  (full 14-metric version)
# =============================================================================


@router.get("/stats", response_model=FraudStatsResponse)
async def get_fraud_stats(
    _api_key: Annotated[str, Depends(verify_api_key)],
    time_range: Annotated[TimeRangePreset | None, Query()] = None,
    date_from: Annotated[str | None, Query()] = None,
    date_to: Annotated[str | None, Query()] = None,
    session: AsyncSession = Depends(get_async_session),
):
    try:
        exempt = await get_exempt_game_names(session)
        now = datetime.now(timezone.utc)
        start_time = None
        end_time = now

        if time_range and time_range != TimeRangePreset.CUSTOM:
            start_time, end_time = get_time_range(time_range)
            if start_time is None:
                start_time = datetime(2020, 1, 1, tzinfo=timezone.utc)
        elif date_from or date_to:
            if date_from:
                try:
                    start_time = datetime.strptime(date_from, "%Y-%m-%d").replace(tzinfo=timezone.utc)
                except ValueError:
                    raise HTTPException(status_code=400, detail="Invalid date_from format. Use YYYY-MM-DD.")
            if date_to:
                try:
                    end_time = datetime.strptime(date_to, "%Y-%m-%d").replace(
                        hour=23, minute=59, second=59, microsecond=999999, tzinfo=timezone.utc,
                    )
                except ValueError:
                    raise HTTPException(status_code=400, detail="Invalid date_to format. Use YYYY-MM-DD.")
        else:
            start_time, end_time = get_time_range(TimeRangePreset.LAST_MONTH)
            if start_time is None:
                start_time = datetime(2020, 1, 1, tzinfo=timezone.utc)

        p1_query = (
            select(DetectedBetLog.player_1.label("player"))
            .where(DetectedBetLog.bet_time >= start_time, DetectedBetLog.bet_time <= end_time)
            .distinct()
        )
        p2_query = (
            select(DetectedBetLog.player_2.label("player"))
            .where(DetectedBetLog.bet_time >= start_time, DetectedBetLog.bet_time <= end_time)
            .distinct()
        )
        if exempt:
            p1_query = p1_query.where(DetectedBetLog.game_name.notin_(exempt))
            p2_query = p2_query.where(DetectedBetLog.game_name.notin_(exempt))
        union_query = union_all(p1_query, p2_query).subquery()
        detected_players_query = select(func.distinct(union_query.c.player))
        detected_players_result = await session.execute(detected_players_query)
        all_detected_players = set(row[0] for row in detected_players_result if row[0])
        detected_count = len(all_detected_players)

        def _empty_metric(label: str, fmt: str = "number") -> MetricValue:
            return MetricValue(value=0, label=label, format=fmt)

        if detected_count == 0:
            return FraudStatsResponse(
                time_period=TimePeriod(start=start_time, end=end_time, time_range=time_range.value if time_range else None),
                metrics={
                    "summary": SummaryMetrics(
                        detected=_empty_metric("Detected"),
                        confirmed=_empty_metric("Confirmed"),
                        blacklisted=_empty_metric("Blacklisted"),
                        monitored=_empty_metric("Monitored"),
                        multi_accounts=_empty_metric("Multi Accounts"),
                        high_bettors=_empty_metric("High Bettors"),
                        high_risk_active=_empty_metric("High Risk Active"),
                        for_forfeiture_amount=_empty_metric("Forfeiture Amount"),
                        forfeited_amount=_empty_metric("Forfeited Amount"),
                        unsolicited_forfeiture_amount=_empty_metric("Unsolicited Forfeiture Amount"),
                        withdrawn_amount=_empty_metric("Withdrawn Amount"),
                        games_detected=_empty_metric("Games Detected"),
                        total_deposit_amount=_empty_metric("Total Deposit Amount", "currency"),
                        total_withdrawn_amount=_empty_metric("Total Withdrawn Amount", "currency"),
                    )
                },
                risk_assessment=RiskAssessment(level="Minimal", color="green"),
                level_breakdown=LevelBreakdown(level_1_monitored=0, level_2_3_confirmed=0, level_4_blacklisted=0),
                flagged_transactions=[],
            )

        detected_players_list = list(all_detected_players)
        dp_query = select(DetectedPlayer).where(DetectedPlayer.player_account.in_(detected_players_list))
        dp_result = await session.execute(dp_query)
        detected_players_data = {dp.player_account: dp for dp in dp_result.scalars().all()}

        confirmed_count = sum(1 for dp in detected_players_data.values() if dp.detection_level >= 2)
        blacklisted_count = sum(1 for dp in detected_players_data.values() if dp.is_blacklisted or dp.detection_level == 4)
        monitored_count = sum(1 for dp in detected_players_data.values() if dp.detection_level == 1)
        multi_accounts = sum(1 for dp in detected_players_data.values() if dp.ip_shared_with_detected)
        high_bettors_count = sum(1 for dp in detected_players_data.values() if dp.total_stake_amount >= Decimal("5000"))

        today_start = now.replace(hour=0, minute=0, second=0, microsecond=0)
        today_p1 = select(DetectedBetLog.player_1.label("player")).where(DetectedBetLog.bet_time >= today_start).distinct()
        today_p2 = select(DetectedBetLog.player_2.label("player")).where(DetectedBetLog.bet_time >= today_start).distinct()
        if exempt:
            today_p1 = today_p1.where(DetectedBetLog.game_name.notin_(exempt))
            today_p2 = today_p2.where(DetectedBetLog.game_name.notin_(exempt))
        today_union = union_all(today_p1, today_p2).subquery()
        high_risk_active = await session.scalar(select(func.count(func.distinct(today_union.c.player)))) or 0

        forfeited_query = (
            select(func.sum(DetectedBetLog.stake_amount))
            .where(DetectedBetLog.bet_time >= start_time, DetectedBetLog.bet_time <= end_time)
        )
        if exempt:
            forfeited_query = forfeited_query.where(DetectedBetLog.game_name.notin_(exempt))
        forfeited_amount = await session.scalar(forfeited_query) or Decimal("0")
        for_forfeiture_amount = forfeited_amount
        unsolicited_forfeiture_amount = forfeited_amount

        withdrawn_query = (
            select(func.sum(DetectedPlayer.success_withdrawal_amount))
            .where(DetectedPlayer.player_account.in_(detected_players_list))
        )
        withdrawn_amount = await session.scalar(withdrawn_query) or Decimal("0")

        games_query = (
            select(func.count(func.distinct(DetectedBetLog.game_name)))
            .where(DetectedBetLog.bet_time >= start_time, DetectedBetLog.bet_time <= end_time)
        )
        if exempt:
            games_query = games_query.where(DetectedBetLog.game_name.notin_(exempt))
        games_detected = await session.scalar(games_query) or 0

        deposit_query = (
            select(func.sum(DepositOrder.amount))
            .where(
                DepositOrder.player_account.in_(detected_players_list),
                DepositOrder.source_created_at >= start_time,
                DepositOrder.source_created_at <= end_time,
            )
        )
        total_deposit_amount = await session.scalar(deposit_query) or Decimal("0")

        total_withdrawn_query = (
            select(func.sum(WithdrawOrder.amount))
            .where(
                WithdrawOrder.player_account.in_(detected_players_list),
                WithdrawOrder.order_stats == "success",
                WithdrawOrder.source_created_at >= start_time,
                WithdrawOrder.source_created_at <= end_time,
            )
        )
        total_withdrawn_amount = await session.scalar(total_withdrawn_query) or Decimal("0")

        level_1_count = sum(1 for dp in detected_players_data.values() if dp.detection_level == 1)
        level_2_3_count = sum(1 for dp in detected_players_data.values() if dp.detection_level in (2, 3))
        level_4_count = sum(1 for dp in detected_players_data.values() if dp.detection_level == 4 or dp.is_blacklisted)

        pending_withdrawal_sum = sum(dp.pending_withdrawal_amount for dp in detected_players_data.values())
        withdrawn_sum = sum(dp.success_withdrawal_amount for dp in detected_players_data.values())

        pending_threshold = Decimal("150000")
        withdrawn_threshold = Decimal("100000")

        if pending_withdrawal_sum >= pending_threshold or withdrawn_sum >= withdrawn_threshold:
            risk_level_str, risk_color = "Critical", "red"
        elif pending_withdrawal_sum >= pending_threshold * Decimal("0.7") or withdrawn_sum >= withdrawn_threshold * Decimal("0.7"):
            risk_level_str, risk_color = "High", "orange"
        elif pending_withdrawal_sum >= pending_threshold * Decimal("0.4") or withdrawn_sum >= withdrawn_threshold * Decimal("0.4"):
            risk_level_str, risk_color = "Medium", "yellow"
        elif pending_withdrawal_sum >= pending_threshold * Decimal("0.1") or withdrawn_sum >= withdrawn_threshold * Decimal("0.1"):
            risk_level_str, risk_color = "Low", "yellow"
        else:
            risk_level_str, risk_color = "Minimal", "green"

        flagged_transactions: list[FlaggedTransaction] = []
        current_date = start_time.replace(hour=0, minute=0, second=0, microsecond=0)
        end_date_dt = end_time.replace(hour=23, minute=59, second=59, microsecond=999999)

        while current_date <= end_date_dt:
            day_start = current_date
            day_end = current_date.replace(hour=23, minute=59, second=59, microsecond=999999)

            day_q = select(DetectedBetLog).where(
                DetectedBetLog.bet_time >= day_start, DetectedBetLog.bet_time <= day_end,
            )
            if exempt:
                day_q = day_q.where(DetectedBetLog.game_name.notin_(exempt))
            day_result = await session.execute(day_q)
            day_detections = day_result.scalars().all()

            day_players: set[str] = set()
            for det in day_detections:
                day_players.add(det.player_1)
                day_players.add(det.player_2)

            day_levels_result = await session.execute(
                select(DetectedPlayer).where(DetectedPlayer.player_account.in_(list(day_players)))
            )
            day_levels = {dp.player_account: dp for dp in day_levels_result.scalars().all()}

            level_counts = {1: 0, 2: 0, 3: 0, 4: 0}
            for dp in day_levels.values():
                lv = min(dp.detection_level, 4) if not dp.is_blacklisted else 4
                level_counts[lv] = level_counts.get(lv, 0) + 1

            flagged_transactions.append(
                FlaggedTransaction(
                    time=current_date.strftime("%b %d"),
                    timestamp=int(current_date.timestamp() * 1000),
                    level_1=level_counts[1],
                    level_2=level_counts[2],
                    level_3=level_counts[3],
                    level_4=level_counts[4],
                    total=len(day_players),
                )
            )
            current_date += timedelta(days=1)

        return FraudStatsResponse(
            time_period=TimePeriod(start=start_time, end=end_time, time_range=time_range.value if time_range else None),
            metrics={
                "summary": SummaryMetrics(
                    detected=MetricValue(value=detected_count, label="Detected", format="number"),
                    confirmed=MetricValue(value=confirmed_count, label="Confirmed", format="number"),
                    blacklisted=MetricValue(value=blacklisted_count, label="Blacklisted", format="number"),
                    monitored=MetricValue(value=monitored_count, label="Monitored", format="number"),
                    multi_accounts=MetricValue(value=multi_accounts, label="Multi Accounts", format="number"),
                    high_bettors=MetricValue(value=high_bettors_count, label="High Bettors", format="number"),
                    high_risk_active=MetricValue(value=high_risk_active, label="High Risk Active", format="number"),
                    for_forfeiture_amount=MetricValue(value=float(for_forfeiture_amount), label="Forfeiture Amount", format="number"),
                    forfeited_amount=MetricValue(value=float(forfeited_amount), label="Forfeited Amount", format="number"),
                    unsolicited_forfeiture_amount=MetricValue(value=float(unsolicited_forfeiture_amount), label="Unsolicited Forfeiture Amount", format="number"),
                    withdrawn_amount=MetricValue(value=float(withdrawn_amount), label="Withdrawn Amount", format="number"),
                    games_detected=MetricValue(value=games_detected, label="Games Detected", format="number"),
                    total_deposit_amount=MetricValue(value=float(total_deposit_amount), label="Total Deposit Amount", format="currency"),
                    total_withdrawn_amount=MetricValue(value=float(total_withdrawn_amount), label="Total Withdrawn Amount", format="currency"),
                )
            },
            risk_assessment=RiskAssessment(
                level=risk_level_str,
                color=risk_color,
                pending_withdrawal_threshold=float(pending_threshold),
                withdrawn_amount_threshold=float(withdrawn_threshold),
            ),
            level_breakdown=LevelBreakdown(
                level_1_monitored=level_1_count,
                level_2_3_confirmed=level_2_3_count,
                level_4_blacklisted=level_4_count,
            ),
            flagged_transactions=flagged_transactions,
        )
    except HTTPException:
        raise
    except Exception as e:
        logger.error("Failed to get fraud stats", error=str(e))
        raise HTTPException(status_code=500, detail=f"Failed to get stats: {e}")


# =============================================================================
# 5. GET /detected-games
# =============================================================================


@router.get("/detected-games", response_model=DetectedGamesResponse)
async def get_detected_games(
    _api_key: Annotated[str, Depends(verify_api_key)],
    time_range: Annotated[TimeRangePreset | None, Query()] = None,
    date_from: Annotated[str | None, Query()] = None,
    date_to: Annotated[str | None, Query()] = None,
    session: AsyncSession = Depends(get_async_session),
):
    try:
        exempt = await get_exempt_game_names(session)
        start_time, end_time, time_range_used = _resolve_aggregate_time_range(time_range, date_from, date_to)
        ck = f"fraud:detected-games:{start_time.isoformat()}:{end_time.isoformat()}"
        cached = await cache_get(ck)
        if cached and isinstance(cached, dict):
            return DetectedGamesResponse(**cached)

        query = (
            select(
                DetectedBetLog.game_name,
                func.sum(DetectedBetLog.stake_amount).label("amount"),
                func.count().label("count"),
            )
            .where(DetectedBetLog.bet_time >= start_time, DetectedBetLog.bet_time <= end_time)
        )
        if exempt:
            query = query.where(DetectedBetLog.game_name.notin_(exempt))
        query = query.group_by(DetectedBetLog.game_name).order_by(func.sum(DetectedBetLog.stake_amount).desc())
        result = await session.execute(query)

        items = [
            DetectedGameItem(game_name=row.game_name, amount=row.amount or Decimal("0"), count=row.count or 0)
            for row in result.all()
        ]
        response = DetectedGamesResponse(
            time_period=TimePeriod(start=start_time, end=end_time, time_range=time_range_used),
            items=items,
        )
        await cache_set(ck, response.model_dump(mode="json"), ttl=settings.cache_ttl_medium)
        return response
    except HTTPException:
        raise
    except Exception as e:
        logger.error("Failed to get detected games", error=str(e))
        raise HTTPException(status_code=500, detail=f"Failed to get detected games: {e}")


# =============================================================================
# 6. GET /deposit-channels
# =============================================================================


@router.get("/deposit-channels", response_model=FlaggedDepositChannelsResponse)
async def get_flagged_deposit_channels(
    _api_key: Annotated[str, Depends(verify_api_key)],
    time_range: Annotated[TimeRangePreset | None, Query()] = None,
    date_from: Annotated[str | None, Query()] = None,
    date_to: Annotated[str | None, Query()] = None,
    session: AsyncSession = Depends(get_async_session),
):
    try:
        exempt = await get_exempt_game_names(session)
        start_time, end_time, time_range_used = _resolve_aggregate_time_range(time_range, date_from, date_to)
        ck = f"fraud:deposit-channels:{start_time.isoformat()}:{end_time.isoformat()}"
        cached = await cache_get(ck)
        if cached and isinstance(cached, dict):
            return FlaggedDepositChannelsResponse(**cached)

        p1_q = (
            select(DetectedBetLog.player_1.label("account"))
            .where(DetectedBetLog.bet_time >= start_time, DetectedBetLog.bet_time <= end_time)
            .distinct()
        )
        p2_q = (
            select(DetectedBetLog.player_2.label("account"))
            .where(DetectedBetLog.bet_time >= start_time, DetectedBetLog.bet_time <= end_time)
            .distinct()
        )
        if exempt:
            p1_q = p1_q.where(DetectedBetLog.game_name.notin_(exempt))
            p2_q = p2_q.where(DetectedBetLog.game_name.notin_(exempt))
        players_subq = union_all(p1_q, p2_q).subquery()
        accounts_subq = select(players_subq.c.account).distinct()

        amount_sum = func.sum(DepositOrder.amount).label("amount")
        query = (
            select(DepositOrder.payment_channel.label("channel"), amount_sum, func.count().label("count"))
            .where(
                DepositOrder.player_account.in_(accounts_subq),
                DepositOrder.source_created_at >= start_time,
                DepositOrder.source_created_at <= end_time,
                DepositOrder.order_stats == "success",
                DepositOrder.payment_channel.isnot(None),
            )
            .group_by(DepositOrder.payment_channel)
            .order_by(amount_sum.desc())
        )
        result = await session.execute(query)

        items = [
            FlaggedChannelItem(channel=row.channel, amount=row.amount or Decimal("0"), count=row.count or 0)
            for row in result.all()
        ]
        response = FlaggedDepositChannelsResponse(
            time_period=TimePeriod(start=start_time, end=end_time, time_range=time_range_used),
            items=items,
        )
        await cache_set(ck, response.model_dump(mode="json"), ttl=settings.cache_ttl_medium)
        return response
    except HTTPException:
        raise
    except Exception as e:
        logger.error("Failed to get flagged deposit channels", error=str(e))
        raise HTTPException(status_code=500, detail=f"Failed to get flagged deposit channels: {e}")


# =============================================================================
# 7. GET /withdrawal-transactions
# =============================================================================


@router.get("/withdrawal-transactions", response_model=WithdrawalTransactionsResponse)
async def get_withdrawal_transactions(
    _api_key: Annotated[str, Depends(verify_api_key)],
    time_range: Annotated[TimeRangePreset | None, Query()] = None,
    date_from: Annotated[str | None, Query()] = None,
    date_to: Annotated[str | None, Query()] = None,
    page: Annotated[int, Query(ge=1)] = 1,
    page_size: Annotated[int, Query(ge=1, le=100)] = 50,
    session: AsyncSession = Depends(get_async_session),
):
    try:
        exempt = await get_exempt_game_names(session)
        has_time_filter = time_range is not None or date_from is not None or date_to is not None

        if has_time_filter:
            start_time, end_time, time_range_used = _resolve_aggregate_time_range(
                time_range, date_from, date_to, default_preset=TimeRangePreset.TODAY,
            )
            p1_q = (
                select(DetectedBetLog.player_1.label("account"))
                .where(DetectedBetLog.bet_time >= start_time, DetectedBetLog.bet_time <= end_time)
                .distinct()
            )
            p2_q = (
                select(DetectedBetLog.player_2.label("account"))
                .where(DetectedBetLog.bet_time >= start_time, DetectedBetLog.bet_time <= end_time)
                .distinct()
            )
            if exempt:
                p1_q = p1_q.where(DetectedBetLog.game_name.notin_(exempt))
                p2_q = p2_q.where(DetectedBetLog.game_name.notin_(exempt))
            players_subq = union_all(p1_q, p2_q).subquery()
            accounts_subq = select(players_subq.c.account).distinct()
        else:
            accounts_subq = select(DetectedPlayer.player_account).distinct()

        base_query = (
            select(WithdrawOrder, DetectedPlayer)
            .join(DetectedPlayer, WithdrawOrder.player_account == DetectedPlayer.player_account)
            .where(WithdrawOrder.player_account.in_(accounts_subq))
        )

        if has_time_filter:
            base_query = base_query.where(
                WithdrawOrder.source_created_at.isnot(None),
                WithdrawOrder.source_created_at >= start_time,
                WithdrawOrder.source_created_at <= end_time,
            )

        count_subq = base_query.subquery()
        total = await session.scalar(select(func.count()).select_from(count_subq)) or 0

        base_query = base_query.order_by(WithdrawOrder.source_created_at.desc().nulls_last())
        offset = (page - 1) * page_size
        base_query = base_query.offset(offset).limit(page_size)

        result = await session.execute(base_query)
        rows = result.all()

        items = [
            WithdrawalTransactionItem(
                order_number=wo.order_number,
                player_account=wo.player_account,
                player_id=wo.player_id,
                amount=wo.amount,
                fee=wo.fee,
                order_stats=wo.order_stats,
                source_created_at=wo.source_created_at,
                transaction_at=wo.transaction_at,
                provider_name=wo.provider_name,
                bank_item_type=wo.bank_item_type,
                detection_level=dp.detection_level,
                detection_level_label=dp.detection_level_label,
                risk_level=dp.risk_level,
            )
            for wo, dp in rows
        ]

        total_pages = (total + page_size - 1) // page_size if total > 0 else 0
        time_period = None
        if has_time_filter:
            time_period = TimePeriod(start=start_time, end=end_time, time_range=time_range_used)

        return WithdrawalTransactionsResponse(
            time_period=time_period,
            items=items,
            total=total,
            page=page,
            page_size=page_size,
            total_pages=total_pages,
        )
    except HTTPException:
        raise
    except Exception as e:
        logger.error("Failed to get withdrawal transactions", error=str(e))
        raise HTTPException(status_code=500, detail=f"Failed to get withdrawal transactions: {e}")


# =============================================================================
# 8. GET /flagged-summary
# =============================================================================


@router.get("/flagged-summary", response_model=FlaggedGraphResponse)
async def get_flagged_summary(
    _api_key: Annotated[str, Depends(verify_api_key)],
    time_range: Annotated[TimeRangePreset | None, Query()] = None,
    date_from: Annotated[str | None, Query()] = None,
    date_to: Annotated[str | None, Query()] = None,
    session: AsyncSession = Depends(get_async_session),
):
    try:
        start_time, end_time, time_range_used = _resolve_aggregate_time_range(
            time_range, date_from, date_to, default_preset=TimeRangePreset.TODAY,
        )
        interval_type = get_interval_type_for_cache(time_range_used, start_time, end_time)
        ck = f"fraud:flagged-summary:{start_time.isoformat()}:{end_time.isoformat()}:{interval_type}"
        cached = await cache_get(ck)
        if cached and isinstance(cached, dict):
            return FlaggedGraphResponse(**cached)

        response = await get_flagged_graph_data(session, start_time, end_time, time_range_used)
        await cache_set(ck, response.model_dump(mode="json"), ttl=settings.cache_ttl_medium)
        return response
    except HTTPException:
        raise
    except Exception as e:
        logger.error("Failed to get flagged summary", error=str(e))
        raise HTTPException(status_code=500, detail=f"Failed to get flagged summary: {e}")


# =============================================================================
# 9. GET /status
# =============================================================================


@router.get("/status", response_model=dict)
async def get_fraud_detection_status(
    _api_key: Annotated[str, Depends(verify_api_key)],
):
    try:
        service = get_fraud_service()
        service_status = await service.get_status()
        scheduler_status = get_fraud_scheduler_status()
        return {"service": service_status, "scheduler": scheduler_status}
    except Exception as e:
        logger.error("Failed to get fraud status", error=str(e))
        raise HTTPException(status_code=500, detail=f"Failed to get status: {e}")


# =============================================================================
# 10. POST /trigger
# =============================================================================


@router.post("/trigger", response_model=dict)
async def trigger_fraud_detection(
    _api_key: Annotated[str, Depends(verify_api_key)],
):
    logger.info("Manual fraud detection trigger requested")
    try:
        result = await trigger_fraud_detection_now()
        return {"status": "completed", "message": "Fraud detection completed successfully", "result": result}
    except Exception as e:
        logger.error("Fraud detection trigger failed", error=str(e))
        raise HTTPException(status_code=500, detail=f"Fraud detection failed: {e}")


# =============================================================================
# 11. POST /scan
# =============================================================================


@router.post("/scan", response_model=dict)
async def scan_all_records(
    _api_key: Annotated[str, Depends(verify_api_key)],
    start_date: Annotated[datetime | None, Query()] = None,
    end_date: Annotated[datetime | None, Query()] = None,
    chunk_hours: Annotated[float, Query(ge=0.5, le=24.0)] = 2.0,
    run_async: Annotated[bool, Query()] = True,
):
    service = get_fraud_service()
    if service.is_running:
        raise HTTPException(status_code=409, detail="A fraud detection job is already running.")

    try:
        if run_async:
            task = scan_all_fraud.apply_async(
                kwargs={
                    "start_date": start_date.isoformat() if start_date else None,
                    "end_date": end_date.isoformat() if end_date else None,
                    "chunk_hours": chunk_hours,
                },
                queue="fraud",
            )
            return {
                "status": "queued",
                "message": "Fraud scan dispatched to Celery worker",
                "task_id": task.id,
                "track_url": f"/api/v1/fraud/scan/status/{task.id}",
                "params": {
                    "start_date": start_date.isoformat() if start_date else None,
                    "end_date": end_date.isoformat() if end_date else None,
                    "chunk_hours": chunk_hours,
                },
            }
        else:
            result = await service.scan_all(start_date=start_date, end_date=end_date, chunk_hours=chunk_hours)
            return {"status": "completed", "message": "Fraud scan completed successfully", "result": result.to_dict()}
    except Exception as e:
        logger.error("Fraud scan failed", error=str(e))
        raise HTTPException(status_code=500, detail=f"Fraud scan failed: {e}")


# =============================================================================
# 11b. GET /scan/status/{task_id}
# =============================================================================


@router.get("/scan/status/{task_id}", response_model=dict)
async def get_scan_task_status(
    _api_key: Annotated[str, Depends(verify_api_key)],
    task_id: str,
):
    from celery.result import AsyncResult
    from src.celery_app import app as celery_app

    result = AsyncResult(task_id, app=celery_app)
    response: dict = {
        "task_id": task_id,
        "status": result.status,
    }
    if result.successful():
        response["result"] = result.result
    elif result.failed():
        response["error"] = str(result.result)
    elif result.status == "STARTED":
        response["info"] = result.info
    return response


# =============================================================================
# 12. POST /scan/days
# =============================================================================


@router.post("/scan/days", response_model=dict)
async def scan_last_n_days(
    _api_key: Annotated[str, Depends(verify_api_key)],
    days: Annotated[int, Query(ge=1, le=365)],
    run_async: Annotated[bool, Query()] = True,
):
    end_date = datetime.now(timezone.utc)
    start_date = end_date - timedelta(days=days)
    return await scan_all_records(
        _api_key=_api_key,
        start_date=start_date,
        end_date=end_date,
        chunk_hours=2.0,
        run_async=run_async,
    )


# =============================================================================
# 13. GET /players
# =============================================================================


@router.get("/players", response_model=DetectedPlayerListResponse)
async def list_detected_players(
    _api_key: Annotated[str, Depends(verify_api_key)],
    page: Annotated[int, Query(ge=1)] = 1,
    page_size: Annotated[int, Query(ge=1, le=100)] = 50,
    time_range: Annotated[TimeRangePreset | None, Query()] = None,
    date_from: Annotated[datetime | None, Query()] = None,
    date_to: Annotated[datetime | None, Query()] = None,
    player_account: Annotated[str | None, Query(max_length=100)] = None,
    detection_level: Annotated[int | None, Query(ge=1, le=5)] = None,
    detection_level_label: Annotated[DetectionLevelEnum | None, Query()] = None,
    risk_level: Annotated[RiskLevelEnum | None, Query()] = None,
    is_blacklisted: Annotated[bool | None, Query()] = None,
    order_by: Annotated[
        str,
        Query(pattern="^(classified_at|detection_level|risk_level|total_stake_amount|detection_count)$"),
    ] = "classified_at",
    order_dir: Annotated[str, Query(pattern="^(asc|desc)$")] = "desc",
    session: AsyncSession = Depends(get_async_session),
):
    try:
        exempt = await get_exempt_game_names(session)
        query = select(DetectedPlayer)

        if time_range or date_from or date_to:
            start_time = None
            end_time = None
            if time_range and time_range != TimeRangePreset.CUSTOM:
                start_time, end_time = get_time_range(time_range)
            if time_range == TimeRangePreset.CUSTOM or date_from or date_to:
                if date_from:
                    start_time = date_from if date_from.tzinfo else date_from.replace(tzinfo=timezone.utc)
                if date_to:
                    end_time = date_to if date_to.tzinfo else date_to.replace(tzinfo=timezone.utc)
            if start_time is not None or end_time is not None:
                p1_q = select(DetectedBetLog.player_1.label("account"))
                p2_q = select(DetectedBetLog.player_2.label("account"))
                if start_time is not None:
                    p1_q = p1_q.where(DetectedBetLog.bet_time >= start_time)
                    p2_q = p2_q.where(DetectedBetLog.bet_time >= start_time)
                if end_time is not None:
                    p1_q = p1_q.where(DetectedBetLog.bet_time <= end_time)
                    p2_q = p2_q.where(DetectedBetLog.bet_time <= end_time)
                if exempt:
                    p1_q = p1_q.where(DetectedBetLog.game_name.notin_(exempt))
                    p2_q = p2_q.where(DetectedBetLog.game_name.notin_(exempt))
                time_filtered = union_all(p1_q, p2_q).subquery()
                accounts_subq = select(time_filtered.c.account).distinct()
                query = query.where(DetectedPlayer.player_account.in_(accounts_subq))

        if player_account:
            query = query.where(DetectedPlayer.player_account.ilike(f"%{player_account}%"))
        if detection_level is not None:
            query = query.where(DetectedPlayer.detection_level == detection_level)
        if detection_level_label is not None:
            query = query.where(DetectedPlayer.detection_level_label == detection_level_label.value)
        if risk_level is not None:
            query = query.where(DetectedPlayer.risk_level == risk_level.value)
        if is_blacklisted is not None:
            query = query.where(DetectedPlayer.is_blacklisted.is_(is_blacklisted))

        count_query = select(func.count()).select_from(query.subquery())
        total = await session.scalar(count_query) or 0

        order_column = getattr(DetectedPlayer, order_by)
        if order_dir == "desc":
            query = query.order_by(order_column.desc())
        else:
            query = query.order_by(order_column.asc())

        offset = (page - 1) * page_size
        query = query.offset(offset).limit(page_size)

        result = await session.execute(query)
        items = result.scalars().all()
        total_pages = (total + page_size - 1) // page_size if total > 0 else 0

        return DetectedPlayerListResponse(
            items=[DetectedPlayerResponse.model_validate(item) for item in items],
            total=total,
            page=page,
            page_size=page_size,
            total_pages=total_pages,
        )
    except Exception as e:
        logger.error("Failed to list detected players", error=str(e))
        raise HTTPException(status_code=500, detail=f"Failed to list detected players: {e}")


# =============================================================================
# 14. GET /players/{player_account}
# =============================================================================


@router.get("/players/{player_account}", response_model=DetectedPlayerResponse)
async def get_detected_player_detail(
    _api_key: Annotated[str, Depends(verify_api_key)],
    player_account: str,
    session: AsyncSession = Depends(get_async_session),
):
    try:
        query = select(DetectedPlayer).where(DetectedPlayer.player_account == player_account)
        result = await session.execute(query)
        player = result.scalar_one_or_none()
        if not player:
            raise HTTPException(status_code=404, detail=f"Detected player not found: {player_account}")
        return DetectedPlayerResponse.model_validate(player)
    except HTTPException:
        raise
    except Exception as e:
        logger.error("Failed to get detected player detail", error=str(e))
        raise HTTPException(status_code=500, detail=f"Failed to get detected player: {e}")


# =============================================================================
# 15. PATCH /players/{player_account}/blacklist
# =============================================================================


@router.patch("/players/{player_account}/blacklist", response_model=DetectedPlayerResponse)
async def toggle_blacklist(
    _api_key: Annotated[str, Depends(verify_api_key)],
    player_account: str,
    body: BlacklistToggleRequest,
    session: AsyncSession = Depends(get_async_session),
):
    try:
        query = select(DetectedPlayer).where(DetectedPlayer.player_account == player_account)
        result = await session.execute(query)
        player = result.scalar_one_or_none()

        if not player:
            raise HTTPException(status_code=404, detail=f"Detected player not found: {player_account}")

        new_label = (
            BLACKLISTED_LABEL
            if body.is_blacklisted
            else LEVEL_LABELS.get(player.detection_level, f"level_{player.detection_level}")
        )

        stmt = (
            update(DetectedPlayer)
            .where(DetectedPlayer.player_account == player_account)
            .values(is_blacklisted=body.is_blacklisted, detection_level_label=new_label)
        )
        await session.execute(stmt)
        await session.commit()

        result = await session.execute(
            select(DetectedPlayer).where(DetectedPlayer.player_account == player_account)
        )
        updated_player = result.scalar_one()

        logger.info("Player blacklist status updated", player_account=player_account, is_blacklisted=body.is_blacklisted)
        return DetectedPlayerResponse.model_validate(updated_player)
    except HTTPException:
        raise
    except Exception as e:
        logger.error("Failed to toggle blacklist", error=str(e))
        raise HTTPException(status_code=500, detail=f"Failed to toggle blacklist: {e}")


# =============================================================================
# 16. POST /classify
# =============================================================================


@router.post("/classify", response_model=dict)
async def trigger_classification(
    _api_key: Annotated[str, Depends(verify_api_key)],
):
    logger.info("Manual classification trigger requested")
    try:
        service = get_fraud_service()
        result = await service.classify_all_players()
        return {"status": "completed", "message": "Player classification completed successfully", "result": result}
    except Exception as e:
        logger.error("Classification trigger failed", error=str(e))
        raise HTTPException(status_code=500, detail=f"Classification failed: {e}")


# =============================================================================
# 17. GET /scheduler/status
# =============================================================================


@router.get("/scheduler/status")
async def fraud_scheduler_status(
    _api_key: Annotated[str, Depends(verify_api_key)],
) -> dict:
    return get_fraud_scheduler_status()
