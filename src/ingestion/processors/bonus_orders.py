from typing import Any

from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncSession

from src.core.config import get_settings
from src.core.logging import get_logger
from src.ingestion.datetime_parse import parse_triton_datetime
from src.ingestion.normalization import normalize_order_status, to_decimal
from src.ingestion.processors.base import BaseProcessor, ProcessingResult
from src.ingestion.utils import stable_bigint_from_account
from src.models.bonus_order import BonusOrder

logger = get_logger(__name__)


class BonusOrdersProcessor(BaseProcessor[BonusOrder]):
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
            stmt = insert(BonusOrder).values(rows)
            stmt = stmt.on_conflict_do_update(
                index_elements=["order_number"],
                set_={
                    "player_account": stmt.excluded.player_account,
                    "player_id": stmt.excluded.player_id,
                    "amount": stmt.excluded.amount,
                    "fee": stmt.excluded.fee,
                    "order_stats": stmt.excluded.order_stats,
                    "source_created_at": stmt.excluded.source_created_at,
                    "transaction_at": stmt.excluded.transaction_at,
                    "promotion_type": stmt.excluded.promotion_type,
                    "promotion_name": stmt.excluded.promotion_name,
                    "auditor": stmt.excluded.auditor,
                },
            )
            await self.session.execute(stmt)
            await self.session.commit()
            result.inserted = len(rows)
        except Exception as e:
            await self.session.rollback()
            logger.exception("bonus_orders batch failed")
            result.failed = len(rows)
            errors.append(str(e))
        result.errors = errors
        return result

    def _transform(self, record: dict[str, Any]) -> dict[str, Any]:
        account = str(record.get("account") or record.get("player_account") or "")
        pid = record.get("member_id") or record.get("player_id")
        player_id = int(pid) if pid is not None else stable_bigint_from_account(account)
        order_num = str(
            record.get("order_number")
            or record.get("id")
            or record.get("order_id")
            or record.get("ref_id"),
        )
        return {
            "order_number": order_num,
            "player_account": account,
            "player_id": player_id,
            "amount": to_decimal(record.get("amount")),
            "fee": to_decimal(record.get("fee"), "0"),
            "order_stats": normalize_order_status(record.get("status") or record.get("order_status")),
            "source_created_at": parse_triton_datetime(
                record.get("created_at") or record.get("source_created_at"), self._tz
            ),
            "transaction_at": parse_triton_datetime(record.get("transaction_at"), self._tz),
            "promotion_type": str(record["promotion_type"])[:100] if record.get("promotion_type") else None,
            "promotion_name": str(record["promotion_name"])[:200] if record.get("promotion_name") else None,
            "auditor": str(record["auditor"])[:200] if record.get("auditor") else None,
        }

    def transform_record(self, record: dict[str, Any]) -> BonusOrder:
        return BonusOrder(**self._transform(record))

    async def get_existing_ids(self, records: list[dict[str, Any]]) -> set[Any]:
        return set()
