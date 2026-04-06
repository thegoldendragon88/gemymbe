from typing import Any

from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncSession

from src.core.config import get_settings
from src.core.logging import get_logger
from src.ingestion.normalization import to_decimal
from src.ingestion.processors.base import BaseProcessor, ProcessingResult
from src.models.player_summary import PlayerSummary

logger = get_logger(__name__)


class PlayerSummariesProcessor(BaseProcessor[PlayerSummary]):
    def __init__(self, session: AsyncSession) -> None:
        super().__init__(session)
        self._tz = get_settings().ingestion_timezone

    async def process(self, records: list[dict[str, Any]]) -> ProcessingResult:
        if not records:
            return ProcessingResult(total=0)
        result = ProcessingResult(total=len(records))
        rows: list[dict[str, Any]] = []
        errors: list[str] = []
        for rec in records:
            try:
                rows.append(self._transform(rec))
            except Exception as e:
                result.failed += 1
                errors.append(str(e))
        if not rows:
            result.errors = errors
            return result
        try:
            stmt = insert(PlayerSummary).values(rows)
            stmt = stmt.on_conflict_do_update(
                index_elements=["player_id"],
                set_={
                    "player_account": stmt.excluded.player_account,
                    "player_wallet_status": stmt.excluded.player_wallet_status,
                    "main_wallet_balance": stmt.excluded.main_wallet_balance,
                    "past_net_winning_amount": stmt.excluded.past_net_winning_amount,
                    "today_net_winning_amount": stmt.excluded.today_net_winning_amount,
                    "past_valid_amount": stmt.excluded.past_valid_amount,
                    "today_valid_amount": stmt.excluded.today_valid_amount,
                    "total_deposit_order_count": stmt.excluded.total_deposit_order_count,
                    "total_deposit_amount": stmt.excluded.total_deposit_amount,
                    "total_withdrawal_amount": stmt.excluded.total_withdrawal_amount,
                    "total_bonus_order_count": stmt.excluded.total_bonus_order_count,
                    "total_bonus_amount": stmt.excluded.total_bonus_amount,
                    "last_active_at": stmt.excluded.last_active_at,
                },
            )
            await self.session.execute(stmt)
            await self.session.commit()
            result.inserted = len(rows)
        except Exception as e:
            await self.session.rollback()
            logger.exception("player_summaries batch failed")
            result.failed = len(rows)
            errors.append(str(e))
        result.errors = errors
        return result

    def _transform(self, record: dict[str, Any]) -> dict[str, Any]:
        mid = record.get("member_id")
        if mid is None:
            raise ValueError("member_id required")
        return {
            "player_id": int(mid),
            "player_account": str(record.get("member") or ""),
            "player_wallet_status": str(record["member_wallet_status"])[:30] if record.get("member_wallet_status") else None,
            "main_wallet_balance": to_decimal(record.get("main_wallet_balance")),
            "past_net_winning_amount": to_decimal(record.get("total_winloss")),
            "today_net_winning_amount": to_decimal(record.get("today_winloss")),
            "past_valid_amount": to_decimal(record.get("total_validstakes")),
            "today_valid_amount": to_decimal(record.get("today_validstakes")),
            "total_deposit_order_count": int(record["total_deposit_count"]) if record.get("total_deposit_count") is not None else None,
            "total_deposit_amount": to_decimal(record.get("total_deposit")),
            "total_withdrawal_amount": to_decimal(record.get("total_withdrawal")),
            "total_bonus_order_count": int(record["total_bonus_count"]) if record.get("total_bonus_count") is not None else None,
            "total_bonus_amount": to_decimal(record.get("total_bonus")),
            "last_active_at": None,
        }

    def transform_record(self, record: dict[str, Any]) -> PlayerSummary:
        return PlayerSummary(**self._transform(record))

    async def get_existing_ids(self, records: list[dict[str, Any]]) -> set[Any]:
        return set()
