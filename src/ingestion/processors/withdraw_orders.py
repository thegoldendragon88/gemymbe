from typing import Any

from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncSession

from src.core.config import get_settings
from src.core.logging import get_logger
from src.ingestion.datetime_parse import parse_triton_datetime
from src.ingestion.normalization import normalize_order_status, to_decimal
from src.ingestion.processors.base import BaseProcessor, ProcessingResult
from src.ingestion.utils import stable_bigint_from_account
from src.models.withdraw_order import WithdrawOrder

logger = get_logger(__name__)


class WithdrawOrdersProcessor(BaseProcessor[WithdrawOrder]):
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
            stmt = insert(WithdrawOrder).values(rows)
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
                    "provider_name": stmt.excluded.provider_name,
                    "auditor": stmt.excluded.auditor,
                    "bank_account": stmt.excluded.bank_account,
                    "bank_item_type": stmt.excluded.bank_item_type,
                },
            )
            await self.session.execute(stmt)
            await self.session.commit()
            result.inserted = len(rows)
        except Exception as e:
            await self.session.rollback()
            logger.exception("withdraw_orders batch failed")
            result.failed = len(rows)
            errors.append(str(e))
        result.errors = errors
        return result

    def _transform(self, record: dict[str, Any]) -> dict[str, Any]:
        account = str(record.get("account") or "")
        amt = to_decimal(record.get("amount"))
        bank_name = record.get("bank_name")
        return {
            "order_number": str(record.get("ref_id") or record.get("id")),
            "player_account": account,
            "player_id": stable_bigint_from_account(account),
            "amount": amt,
            "fee": to_decimal(record.get("fee"), "0"),
            "order_stats": normalize_order_status(record.get("status")),
            "source_created_at": parse_triton_datetime(record.get("created_at"), self._tz),
            "transaction_at": parse_triton_datetime(record.get("transaction_at"), self._tz),
            "provider_name": str(bank_name)[:100] if bank_name else None,
            "auditor": str(record["updated_by"]) if record.get("updated_by") else None,
            "bank_account": str(record["account_no"])[:100] if record.get("account_no") else None,
            "bank_item_type": str(bank_name)[:50] if bank_name else None,
        }

    def transform_record(self, record: dict[str, Any]) -> WithdrawOrder:
        return WithdrawOrder(**self._transform(record))

    async def get_existing_ids(self, records: list[dict[str, Any]]) -> set[Any]:
        return set()
