from typing import Any

from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncSession

from src.core.config import get_settings
from src.core.logging import get_logger
from src.ingestion.datetime_parse import parse_triton_datetime
from src.ingestion.processors.base import BaseProcessor, ProcessingResult
from src.models.player_login_ip_log import PlayerLoginIpLog

logger = get_logger(__name__)


class PlayerLoginIpLogsProcessor(BaseProcessor[PlayerLoginIpLog]):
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
            stmt = insert(PlayerLoginIpLog).values(rows)
            stmt = stmt.on_conflict_do_update(
                index_elements=["external_id"],
                set_={
                    "player_id": stmt.excluded.player_id,
                    "account": stmt.excluded.account,
                    "ip": stmt.excluded.ip,
                    "country": stmt.excluded.country,
                    "region": stmt.excluded.region,
                    "city": stmt.excluded.city,
                    "login_at": stmt.excluded.login_at,
                },
            )
            await self.session.execute(stmt)
            await self.session.commit()
            result.inserted = len(rows)
        except Exception as e:
            await self.session.rollback()
            logger.exception("ip_logs batch failed")
            result.failed = len(rows)
            errors.append(str(e))
        result.errors = errors
        return result

    def _transform(self, record: dict[str, Any]) -> dict[str, Any]:
        mid = record.get("member_id") or record.get("player_id")
        if mid is None:
            raise ValueError("member_id required")
        city = record.get("city")
        return {
            "external_id": int(record["id"]),
            "player_id": int(mid),
            "account": str(record.get("member") or record.get("account")),
            "ip": str(record.get("ip") or ""),
            "country": None,
            "region": None,
            "city": str(city)[:200] if city else None,
            "login_at": parse_triton_datetime(record.get("login_at"), self._tz),
        }

    def transform_record(self, record: dict[str, Any]) -> PlayerLoginIpLog:
        return PlayerLoginIpLog(**self._transform(record))

    async def get_existing_ids(self, records: list[dict[str, Any]]) -> set[Any]:
        return set()
