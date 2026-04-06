from typing import Any

from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncSession

from src.core.config import get_settings
from src.core.logging import get_logger
from src.ingestion.datetime_parse import parse_triton_datetime
from src.ingestion.processors.base import BaseProcessor, ProcessingResult
from src.models.player_bank_card import PlayerBankCard

logger = get_logger(__name__)


class PlayerBankCardsProcessor(BaseProcessor[PlayerBankCard]):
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
            stmt = insert(PlayerBankCard).values(rows)
            stmt = stmt.on_conflict_do_update(
                index_elements=["player_id", "bank_account"],
                set_={
                    "player_account": stmt.excluded.player_account,
                    "bank_name": stmt.excluded.bank_name,
                    "bank_card_type": stmt.excluded.bank_card_type,
                    "bank_card_created_at": stmt.excluded.bank_card_created_at,
                    "bank_card_approved_at": stmt.excluded.bank_card_approved_at,
                },
            )
            await self.session.execute(stmt)
            await self.session.commit()
            result.inserted = len(rows)
        except Exception as e:
            await self.session.rollback()
            logger.exception("bank_cards batch failed")
            result.failed = len(rows)
            errors.append(str(e))
        result.errors = errors
        return result

    def _transform(self, record: dict[str, Any]) -> dict[str, Any]:
        mid = record.get("member_id") or record.get("player_id")
        if mid is None:
            raise ValueError("member_id required")
        btype = record.get("bank_card_type") or record.get("bank_name")
        acct = str(record.get("member") or "")
        # Use bank_name + type as pseudo account if no account number
        bank_account = str(btype or "default")
        return {
            "player_id": int(mid),
            "player_account": acct,
            "bank_name": str(record["bank_name"])[:200] if record.get("bank_name") else None,
            "bank_account": bank_account[:100],
            "bank_card_type": str(btype)[:50] if btype else None,
            "bank_card_created_at": parse_triton_datetime(record.get("bank_card_created_at"), self._tz),
            "bank_card_approved_at": parse_triton_datetime(record.get("last_used_at"), self._tz),
        }

    def transform_record(self, record: dict[str, Any]) -> PlayerBankCard:
        return PlayerBankCard(**self._transform(record))

    async def get_existing_ids(self, records: list[dict[str, Any]]) -> set[Any]:
        return set()
