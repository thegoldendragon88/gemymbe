from typing import Any

from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncSession

from src.core.config import get_settings
from src.core.logging import get_logger
from src.ingestion.datetime_parse import parse_triton_datetime
from src.ingestion.processors.base import BaseProcessor, ProcessingResult
from src.models.last_login_player import LastLoginPlayer

logger = get_logger(__name__)


class LastLoginPlayersProcessor(BaseProcessor[LastLoginPlayer]):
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
            stmt = insert(LastLoginPlayer).values(rows)
            stmt = stmt.on_conflict_do_update(
                index_elements=["player_id"],
                set_={"current_sign_in_at": stmt.excluded.current_sign_in_at},
            )
            await self.session.execute(stmt)
            await self.session.commit()
            result.inserted = len(rows)
        except Exception as e:
            await self.session.rollback()
            logger.exception("last_login_players batch failed")
            result.failed = len(rows)
            errors.append(str(e))
        result.errors = errors
        return result

    def _transform(self, record: dict[str, Any]) -> dict[str, Any]:
        mid = record.get("member_id") or record.get("player_id")
        if mid is None:
            raise ValueError("member_id required")
        at = parse_triton_datetime(record.get("current_sign_in_at"), self._tz)
        if at is None:
            raise ValueError("current_sign_in_at required")
        return {"player_id": int(mid), "current_sign_in_at": at}

    def transform_record(self, record: dict[str, Any]) -> LastLoginPlayer:
        return LastLoginPlayer(**self._transform(record))

    async def get_existing_ids(self, records: list[dict[str, Any]]) -> set[Any]:
        return set()
