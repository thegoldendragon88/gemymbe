from typing import Any

from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncSession

from src.core.config import get_settings
from src.core.logging import get_logger
from src.ingestion.datetime_parse import parse_triton_datetime
from src.ingestion.normalization import to_decimal
from src.ingestion.processors.base import BaseProcessor, ProcessingResult
from src.models.triton_bonus_catalog import TritonBonusCatalog

logger = get_logger(__name__)


class TritonBonusCatalogProcessor(BaseProcessor[TritonBonusCatalog]):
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
            stmt = insert(TritonBonusCatalog).values(rows)
            stmt = stmt.on_conflict_do_update(
                index_elements=["external_id"],
                set_={
                    "bonus_type": stmt.excluded.bonus_type,
                    "bonus_code": stmt.excluded.bonus_code,
                    "bonus_description": stmt.excluded.bonus_description,
                    "min_deposit": stmt.excluded.min_deposit,
                    "min_bonus_amount": stmt.excluded.min_bonus_amount,
                    "max_bonus_amount": stmt.excluded.max_bonus_amount,
                    "percentage_multiplier": stmt.excluded.percentage_multiplier,
                    "turnover_multiplier": stmt.excluded.turnover_multiplier,
                    "source_created_at": stmt.excluded.source_created_at,
                    "campaigns_start_at": stmt.excluded.campaigns_start_at,
                    "campaigns_end_at": stmt.excluded.campaigns_end_at,
                },
            )
            await self.session.execute(stmt)
            await self.session.commit()
            result.inserted = len(rows)
        except Exception as e:
            await self.session.rollback()
            logger.exception("triton_bonus_catalog batch failed")
            result.failed = len(rows)
            errors.append(str(e))
        result.errors = errors
        return result

    def _transform(self, record: dict[str, Any]) -> dict[str, Any]:
        return {
            "external_id": int(record["id"]),
            "bonus_type": int(record["bonus_type"]) if record.get("bonus_type") is not None else None,
            "bonus_code": str(record["bonus_code"])[:100] if record.get("bonus_code") else None,
            "bonus_description": str(record["bonus_description"]) if record.get("bonus_description") else None,
            "min_deposit": to_decimal(record.get("min_deposit")) if record.get("min_deposit") is not None else None,
            "min_bonus_amount": to_decimal(record.get("min_bonus_amount")) if record.get("min_bonus_amount") is not None else None,
            "max_bonus_amount": to_decimal(record.get("max_bonus_amount")) if record.get("max_bonus_amount") is not None else None,
            "percentage_multiplier": to_decimal(record.get("percentage_multiplier")) if record.get("percentage_multiplier") is not None else None,
            "turnover_multiplier": int(record["turnover_multiplier"]) if record.get("turnover_multiplier") is not None else None,
            "source_created_at": parse_triton_datetime(record.get("created_at"), self._tz),
            "campaigns_start_at": parse_triton_datetime(record.get("campaigns_start_at"), self._tz),
            "campaigns_end_at": parse_triton_datetime(record.get("campaigns_end_at"), self._tz),
        }

    def transform_record(self, record: dict[str, Any]) -> TritonBonusCatalog:
        return TritonBonusCatalog(**self._transform(record))

    async def get_existing_ids(self, records: list[dict[str, Any]]) -> set[Any]:
        return set()
