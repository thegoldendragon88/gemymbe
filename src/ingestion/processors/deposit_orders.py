from typing import Any

from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncSession

from src.core.config import get_settings
from src.core.logging import get_logger
from src.ingestion.datetime_parse import parse_triton_datetime
from src.ingestion.normalization import normalize_order_status, to_decimal
from src.ingestion.processors.base import BaseProcessor, ProcessingResult
from src.models.deposit_order import DepositOrder

logger = get_logger(__name__)


class DepositOrdersProcessor(BaseProcessor[DepositOrder]):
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
            stmt = insert(DepositOrder).values(rows)
            stmt = stmt.on_conflict_do_update(
                index_elements=["order_number"],
                set_={
                    "player_account": stmt.excluded.player_account,
                    "amount": stmt.excluded.amount,
                    "fee": stmt.excluded.fee,
                    "order_stats": stmt.excluded.order_stats,
                    "source_created_at": stmt.excluded.source_created_at,
                    "transaction_at": stmt.excluded.transaction_at,
                    "payment_channel": stmt.excluded.payment_channel,
                    "payment_method": stmt.excluded.payment_method,
                    "auditor": stmt.excluded.auditor,
                },
            )
            await self.session.execute(stmt)
            await self.session.commit()
            result.inserted = len(rows)
        except Exception as e:
            await self.session.rollback()
            logger.exception("deposit_orders batch failed")
            result.failed = len(rows)
            errors.append(str(e))
        result.errors = errors
        return result

    def _transform(self, record: dict[str, Any]) -> dict[str, Any]:
        pm = record.get("payment_method")
        return {
            "order_number": str(record.get("id") or record.get("order_number")),
            "player_account": str(record.get("account") or record.get("player_account")),
            "amount": to_decimal(record.get("amount")),
            "fee": to_decimal(record.get("fee"), "0"),
            "order_stats": normalize_order_status(record.get("status")),
            "source_created_at": parse_triton_datetime(record.get("created_at"), self._tz),
            "transaction_at": parse_triton_datetime(record.get("transaction_at"), self._tz),
            "payment_channel": str(pm)[:100] if pm else None,
            "payment_method": str(pm)[:100] if pm else None,
            "auditor": str(record["updated_by"])[:200] if record.get("updated_by") else None,
        }

    def transform_record(self, record: dict[str, Any]) -> DepositOrder:
        return DepositOrder(**self._transform(record))

    async def get_existing_ids(self, records: list[dict[str, Any]]) -> set[Any]:
        return set()
