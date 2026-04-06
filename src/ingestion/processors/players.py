from typing import Any

from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncSession

from src.core.config import get_settings
from src.core.logging import get_logger
from src.ingestion.datetime_parse import parse_triton_datetime
from src.ingestion.normalization import to_decimal
from src.ingestion.processors.base import BaseProcessor, ProcessingResult
from src.models.player import Player

logger = get_logger(__name__)


class PlayersProcessor(BaseProcessor[Player]):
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
            stmt = insert(Player).values(rows)
            stmt = stmt.on_conflict_do_update(
                index_elements=["player_id"],
                set_={
                    "account": stmt.excluded.account,
                    "total_bet_amount": stmt.excluded.total_bet_amount,
                    "total_payout_amount": stmt.excluded.total_payout_amount,
                    "net_winning_amount": stmt.excluded.net_winning_amount,
                    "bet_count": stmt.excluded.bet_count,
                    "first_bet_time": stmt.excluded.first_bet_time,
                    "last_active_at": stmt.excluded.last_active_at,
                },
            )
            await self.session.execute(stmt)
            await self.session.commit()
            result.inserted = len(rows)
        except Exception as e:
            await self.session.rollback()
            logger.exception("players batch failed")
            result.failed = len(rows)
            errors.append(str(e))
        result.errors = errors
        return result

    def _transform(self, record: dict[str, Any]) -> dict[str, Any]:
        mid = record.get("member_id") or record.get("player_id")
        if mid is None:
            raise ValueError("member_id required")
        return {
            "player_id": int(mid),
            "account": str(record.get("member") or record.get("account")),
            "total_bet_amount": None,
            "total_payout_amount": None,
            "net_winning_amount": (
                to_decimal(record.get("today_winloss"))
                if record.get("today_winloss") is not None
                else None
            ),
            "bet_count": None,
            "first_bet_time": parse_triton_datetime(record.get("register_on"), self._tz),
            "last_active_at": parse_triton_datetime(
                record.get("last_login_on") or record.get("register_on"),
                self._tz,
            ),
        }

    def transform_record(self, record: dict[str, Any]) -> Player:
        return Player(**self._transform(record))

    async def get_existing_ids(self, records: list[dict[str, Any]]) -> set[Any]:
        return set()
