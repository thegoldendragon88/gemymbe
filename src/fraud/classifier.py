"""Level and risk classification engine for detected players."""

import json
from datetime import datetime, timezone
from decimal import Decimal
from typing import Any

from sqlalchemy import case, delete, func, literal_column, or_, select, union_all
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncSession

from src.core.logging import get_logger
from src.fraud.constants import (
    BET_AMOUNT_THRESHOLD,
    BLACKLISTED_LABEL,
    LEVEL_LABELS,
    NET_WIN_LOW_THRESHOLD,
    PENDING_WITHDRAWAL_HIGH_THRESHOLD,
    PENDING_WITHDRAWAL_MEDIUM_THRESHOLD,
    SUCCESS_WITHDRAWAL_THRESHOLD,
    DetectionLevel,
    RiskLevel,
)
from src.fraud.game_exceptions import get_exempt_game_names
from src.models.bonus_order import BonusOrder
from src.models.detected_bet_log import DetectedBetLog
from src.models.detected_player import DetectedPlayer
from src.models.player import Player
from src.models.player_login_ip_log import PlayerLoginIpLog
from src.models.withdraw_order import WithdrawOrder

logger = get_logger(__name__)


class ClassificationResult:
    def __init__(
        self,
        total: int = 0,
        classified: int = 0,
        updated: int = 0,
        failed: int = 0,
        errors: list[str] | None = None,
    ) -> None:
        self.total = total
        self.classified = classified
        self.updated = updated
        self.failed = failed
        self.errors = errors or []

    def to_dict(self) -> dict[str, Any]:
        return {
            "total": self.total,
            "classified": self.classified,
            "updated": self.updated,
            "failed": self.failed,
            "errors": self.errors[:10] if self.errors else [],
        }


class LevelClassifier:
    async def classify_players(
        self,
        session: AsyncSession,
        player_accounts: list[str],
    ) -> ClassificationResult:
        if not player_accounts:
            return ClassificationResult()

        unique_accounts = sorted(set(player_accounts))
        all_detected_accounts = await self._get_all_detected_accounts(session)
        result = ClassificationResult(total=len(unique_accounts))

        for account in unique_accounts:
            try:
                classification = await self._classify_single_player(
                    session, account, all_detected_accounts
                )
                await self._save_classification(session, classification)
                result.classified += 1
            except Exception as e:
                logger.error("Failed to classify player %s: %s", account, e)
                result.failed += 1
                result.errors.append(f"{account}: {e}")

        await session.commit()
        return result

    async def classify_all(self, session: AsyncSession) -> ClassificationResult:
        all_accounts = await self._get_all_detected_accounts(session)
        result = await self.classify_players(session, all_accounts)

        if all_accounts:
            stmt = delete(DetectedPlayer).where(
                DetectedPlayer.player_account.notin_(all_accounts)
            )
            deleted = await session.execute(stmt)
            if deleted.rowcount and deleted.rowcount > 0:
                logger.info("Removed orphaned detected_players count=%d", deleted.rowcount)
                await session.commit()
        else:
            await session.execute(delete(DetectedPlayer))
            await session.commit()

        return result

    # ------------------------------------------------------------------
    # Single-player classification
    # ------------------------------------------------------------------

    async def _classify_single_player(
        self,
        session: AsyncSession,
        account: str,
        all_detected_accounts: list[str],
    ) -> dict[str, Any]:
        bet_data = await self._get_player_bet_data(session, account)
        bonus_data = await self._get_bonus_data(session, account)
        withdrawal_data = await self._get_withdrawal_data(session, account)
        ip_data = await self._check_ip_shared(session, account, all_detected_accounts)
        net_win = await self._get_net_win(session, account)
        is_blacklisted = await self._is_currently_blacklisted(session, account)

        level = self._determine_level(
            total_stake=bet_data["total_stake_amount"],
            has_bonus=bonus_data["has_bonus_orders"],
            pending_withdrawal=withdrawal_data["pending_withdrawal_amount"],
            success_withdrawal=withdrawal_data["success_withdrawal_amount"],
            ip_shared=ip_data["ip_shared"],
        )
        risk = self._determine_risk(
            level=level,
            net_win=net_win,
            pending_withdrawal=withdrawal_data["pending_withdrawal_amount"],
            success_withdrawal=withdrawal_data["success_withdrawal_amount"],
        )

        level_label = BLACKLISTED_LABEL if is_blacklisted else LEVEL_LABELS.get(level, f"level_{level}")
        now = datetime.now(timezone.utc)

        return {
            "player_account": account,
            "detection_level": level,
            "detection_level_label": level_label,
            "risk_level": risk,
            "total_stake_amount": bet_data["total_stake_amount"],
            "total_net_win": net_win,
            "has_bonus_orders": bonus_data["has_bonus_orders"],
            "bonus_order_count": bonus_data["bonus_order_count"],
            "pending_withdrawal_amount": withdrawal_data["pending_withdrawal_amount"],
            "success_withdrawal_amount": withdrawal_data["success_withdrawal_amount"],
            "ip_shared_with_detected": ip_data["ip_shared"],
            "shared_ip_accounts": json.dumps(ip_data["shared_accounts"]) if ip_data["shared_accounts"] else None,
            "detection_count": bet_data["detection_count"],
            "first_detected_at": bet_data["first_detected_at"],
            "last_detected_at": bet_data["last_detected_at"],
            "classified_at": now,
            "is_blacklisted": is_blacklisted,
        }

    # ------------------------------------------------------------------
    # Data-gathering helpers
    # ------------------------------------------------------------------

    async def _get_all_detected_accounts(self, session: AsyncSession) -> list[str]:
        exempt = await get_exempt_game_names(session)
        p1_q = select(DetectedBetLog.player_1.label("account"))
        p2_q = select(DetectedBetLog.player_2.label("account"))
        if exempt:
            p1_q = p1_q.where(DetectedBetLog.game_name.notin_(exempt))
            p2_q = p2_q.where(DetectedBetLog.game_name.notin_(exempt))
        combined = union_all(p1_q, p2_q).subquery()
        query = select(func.distinct(combined.c.account))
        result = await session.execute(query)
        return [row[0] for row in result.all()]

    async def _get_player_bet_data(self, session: AsyncSession, account: str) -> dict[str, Any]:
        exempt = await get_exempt_game_names(session)
        query = (
            select(
                func.coalesce(func.sum(DetectedBetLog.stake_amount), 0).label("total_stake"),
                func.count().label("det_count"),
                func.min(DetectedBetLog.detected_at).label("first_det"),
                func.max(DetectedBetLog.detected_at).label("last_det"),
            )
            .where(or_(DetectedBetLog.player_1 == account, DetectedBetLog.player_2 == account))
        )
        if exempt:
            query = query.where(DetectedBetLog.game_name.notin_(exempt))
        row = (await session.execute(query)).one()
        return {
            "total_stake_amount": Decimal(str(row.total_stake)),
            "detection_count": row.det_count,
            "first_detected_at": row.first_det,
            "last_detected_at": row.last_det,
        }

    async def _get_bonus_data(self, session: AsyncSession, account: str) -> dict[str, Any]:
        count = await session.scalar(
            select(func.count()).select_from(BonusOrder).where(BonusOrder.player_account == account)
        ) or 0
        return {"has_bonus_orders": count > 0, "bonus_order_count": count}

    async def _get_withdrawal_data(self, session: AsyncSession, account: str) -> dict[str, Any]:
        query = (
            select(
                func.coalesce(
                    func.sum(case((func.lower(WithdrawOrder.order_stats) == "pending", WithdrawOrder.amount), else_=literal_column("0"))),
                    0,
                ).label("pending_amount"),
                func.coalesce(
                    func.sum(case((func.lower(WithdrawOrder.order_stats) == "success", WithdrawOrder.amount), else_=literal_column("0"))),
                    0,
                ).label("success_amount"),
            )
            .select_from(WithdrawOrder)
            .where(WithdrawOrder.player_account == account)
        )
        row = (await session.execute(query)).one()
        return {
            "pending_withdrawal_amount": Decimal(str(row.pending_amount)),
            "success_withdrawal_amount": Decimal(str(row.success_amount)),
        }

    async def _check_ip_shared(
        self, session: AsyncSession, account: str, all_detected_accounts: list[str],
    ) -> dict[str, Any]:
        other_accounts = [a for a in all_detected_accounts if a != account]
        if not other_accounts:
            return {"ip_shared": False, "shared_accounts": []}

        player_ips_result = await session.execute(
            select(func.distinct(PlayerLoginIpLog.ip)).where(PlayerLoginIpLog.account == account)
        )
        player_ips = {r[0] for r in player_ips_result.all()}
        if not player_ips:
            return {"ip_shared": False, "shared_accounts": []}

        shared_result = await session.execute(
            select(func.distinct(PlayerLoginIpLog.account)).where(
                PlayerLoginIpLog.ip.in_(player_ips),
                PlayerLoginIpLog.account != account,
                PlayerLoginIpLog.account.in_(other_accounts),
            )
        )
        shared_accounts = sorted([r[0] for r in shared_result.all()])
        return {"ip_shared": len(shared_accounts) > 0, "shared_accounts": shared_accounts}

    async def _get_net_win(self, session: AsyncSession, account: str) -> Decimal:
        value = await session.scalar(
            select(Player.net_winning_amount).where(Player.account == account)
        )
        return Decimal(str(value)) if value is not None else Decimal("0")

    async def _is_currently_blacklisted(self, session: AsyncSession, account: str) -> bool:
        value = await session.scalar(
            select(DetectedPlayer.is_blacklisted).where(DetectedPlayer.player_account == account)
        )
        return bool(value) if value is not None else False

    # ------------------------------------------------------------------
    # Rule engines
    # ------------------------------------------------------------------

    @staticmethod
    def _determine_level(
        total_stake: Decimal,
        has_bonus: bool,
        pending_withdrawal: Decimal,
        success_withdrawal: Decimal,
        ip_shared: bool,
    ) -> int:
        has_pending = pending_withdrawal > 0
        has_success = success_withdrawal > 0
        high_stake = total_stake >= BET_AMOUNT_THRESHOLD

        if high_stake and has_bonus and has_success and ip_shared:
            return DetectionLevel.LEVEL_5
        if high_stake and has_bonus and has_pending and ip_shared:
            return DetectionLevel.LEVEL_4
        if high_stake and has_bonus:
            return DetectionLevel.LEVEL_3
        if high_stake:
            return DetectionLevel.LEVEL_2
        return DetectionLevel.LEVEL_1

    @staticmethod
    def _determine_risk(
        level: int,
        net_win: Decimal,
        pending_withdrawal: Decimal,
        success_withdrawal: Decimal,
    ) -> str:
        if (
            level >= DetectionLevel.LEVEL_2
            and net_win > NET_WIN_LOW_THRESHOLD
            and pending_withdrawal >= PENDING_WITHDRAWAL_HIGH_THRESHOLD
            and success_withdrawal >= SUCCESS_WITHDRAWAL_THRESHOLD
        ):
            return RiskLevel.HIGH

        if (
            net_win > NET_WIN_LOW_THRESHOLD
            and PENDING_WITHDRAWAL_MEDIUM_THRESHOLD <= pending_withdrawal < PENDING_WITHDRAWAL_HIGH_THRESHOLD
            and 0 < success_withdrawal < SUCCESS_WITHDRAWAL_THRESHOLD
        ):
            return RiskLevel.MEDIUM

        if level >= DetectionLevel.LEVEL_2 and (
            net_win > NET_WIN_LOW_THRESHOLD
            or pending_withdrawal >= PENDING_WITHDRAWAL_MEDIUM_THRESHOLD
            or success_withdrawal > 0
        ):
            return RiskLevel.MEDIUM

        return RiskLevel.LOW

    # ------------------------------------------------------------------
    # Persistence
    # ------------------------------------------------------------------

    async def _save_classification(self, session: AsyncSession, data: dict[str, Any]) -> None:
        stmt = insert(DetectedPlayer).values(data)
        update_cols = {
            col: stmt.excluded[col]
            for col in data
            if col not in ("player_account", "is_blacklisted")
        }
        update_cols["is_blacklisted"] = stmt.excluded.is_blacklisted
        update_cols["updated_at"] = func.now()

        stmt = stmt.on_conflict_do_update(
            index_elements=["player_account"],
            set_=update_cols,
        )
        await session.execute(stmt)
