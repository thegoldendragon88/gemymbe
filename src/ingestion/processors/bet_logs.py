import json
from typing import Any

from sqlalchemy import select
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncSession

from src.core.config import get_settings
from src.core.logging import get_logger
from src.ingestion.datetime_parse import parse_triton_datetime
from src.ingestion.normalization import normalize_game_category, normalize_game_result, to_decimal
from src.ingestion.processors.base import BaseProcessor, ProcessingResult
from src.models.bet_log import BetLog

logger = get_logger(__name__)

# Triton / partner payloads may use different keys for the round id fraud uses as match_id.
_MATCH_ID_KEYS = (
    "match_id",
    "round_id",
    "game_round_id",
    "roundId",
    "gameRoundId",
    "game_round",
    "table_id",
    "tableId",
)


def _resolve_match_id(record: dict[str, Any]) -> str | None:
    for key in _MATCH_ID_KEYS:
        raw = record.get(key)
        if raw is None:
            continue
        s = str(raw).strip()
        if s:
            return s
    details = record.get("details")
    if isinstance(details, str):
        text = details.strip()
        if text.startswith("{"):
            try:
                payload = json.loads(text)
            except json.JSONDecodeError:
                return None
            if isinstance(payload, dict):
                for key in _MATCH_ID_KEYS:
                    v = payload.get(key)
                    if v is not None and str(v).strip():
                        return str(v).strip()
    return None


class BetLogsProcessor(BaseProcessor[BetLog]):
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
                rows.append(self._transform_to_dict(rec))
            except Exception as e:
                result.failed += 1
                errors.append(str(e))
        if not rows:
            result.errors = errors
            return result
        try:
            transaction_ids = [int(row["transaction_id"]) for row in rows]
            existing_ids = await self.get_existing_ids_from_transaction_ids(transaction_ids)
            stmt = insert(BetLog).values(rows)
            stmt = stmt.on_conflict_do_update(
                index_elements=["transaction_id"],
                set_={
                    "game_provider": stmt.excluded.game_provider,
                    "game_category": stmt.excluded.game_category,
                    "game_name": stmt.excluded.game_name,
                    "bet_time": stmt.excluded.bet_time,
                    "player_account": stmt.excluded.player_account,
                    "stake_amount": stmt.excluded.stake_amount,
                    "payout_amount": stmt.excluded.payout_amount,
                    "net_winning_amount": stmt.excluded.net_winning_amount,
                    "game_result": stmt.excluded.game_result,
                    "bet_id": stmt.excluded.bet_id,
                    "match_id": stmt.excluded.match_id,
                    "confirmed_at": stmt.excluded.confirmed_at,
                    "details": stmt.excluded.details,
                },
            )
            await self.session.execute(stmt)
            await self.session.commit()
            result.inserted = len(rows) - len(existing_ids)
            result.skipped = len(existing_ids)
        except Exception as e:
            await self.session.rollback()
            logger.exception("bet_logs batch failed")
            result.inserted = 0
            result.failed = len(rows)
            errors.append(str(e))
        result.errors = errors
        return result

    def _game_result_key(self, record: dict[str, Any]) -> str:
        return record.get("game_result") or record.get("game-result") or ""

    def _transform_to_dict(self, record: dict[str, Any]) -> dict[str, Any]:
        match_id = _resolve_match_id(record)
        if match_id == "":
            match_id = None
        bet_time = parse_triton_datetime(record.get("bet_time"), self._tz)
        confirmed = parse_triton_datetime(record.get("confirmed_at"), self._tz) or bet_time
        if bet_time is None or confirmed is None:
            raise ValueError("bet_time/confirmed_at required")
        details = record.get("details")
        if details is not None and not isinstance(details, str):
            details = str(details)
        return {
            "transaction_id": int(record["transaction_id"]),
            "game_provider": str(record.get("game_provider") or ""),
            "game_category": normalize_game_category(record.get("game_category")),
            "game_name": str(record.get("game_name") or ""),
            "bet_time": bet_time,
            "player_account": str(record.get("player_account") or ""),
            "stake_amount": to_decimal(record.get("stake_amount")),
            "payout_amount": to_decimal(record.get("payout_amount")),
            "net_winning_amount": to_decimal(record.get("net_winning_amount")),
            "game_result": normalize_game_result(self._game_result_key(record)),
            "bet_id": str(record.get("bet_id") or record.get("transaction_id")),
            "match_id": str(match_id) if match_id else None,
            "confirmed_at": confirmed,
            "details": details,
        }

    def transform_record(self, record: dict[str, Any]) -> BetLog:
        return BetLog(**self._transform_to_dict(record))

    async def get_existing_ids(self, records: list[dict[str, Any]]) -> set[Any]:
        tx_ids: list[int] = []
        for record in records:
            tx_id = record.get("transaction_id")
            if tx_id is None:
                continue
            try:
                tx_ids.append(int(tx_id))
            except (TypeError, ValueError):
                continue
        if not tx_ids:
            return set()
        return await self.get_existing_ids_from_transaction_ids(tx_ids)

    async def get_existing_ids_from_transaction_ids(self, tx_ids: list[int]) -> set[Any]:
        if not tx_ids:
            return set()
        result = await self.session.execute(
            select(BetLog.transaction_id).where(BetLog.transaction_id.in_(tx_ids))
        )
        return set(result.scalars().all())
