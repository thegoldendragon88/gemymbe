"""
Triton ingestion service: endpoint registry, fetch, batch processors, job status.
"""

from __future__ import annotations

import asyncio
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from typing import Any

from sqlalchemy.dialects.postgresql import insert

from src.core.config import settings
from src.core.exceptions import IngestionException
from src.core.logging import get_logger
from src.db.postgres.session import get_session_context, get_session_context_fresh
from src.ingestion.datetime_parse import parse_triton_datetime
from src.ingestion.processors.base import BaseProcessor, ProcessingResult
from src.ingestion.processors.bet_logs import BetLogsProcessor
from src.ingestion.processors.bonus_orders import BonusOrdersProcessor
from src.ingestion.processors.deposit_orders import DepositOrdersProcessor
from src.ingestion.processors.last_active_players import LastActivePlayersProcessor
from src.ingestion.processors.last_login_players import LastLoginPlayersProcessor
from src.ingestion.processors.player_bank_cards import PlayerBankCardsProcessor
from src.ingestion.processors.player_login_ip_logs import PlayerLoginIpLogsProcessor
from src.ingestion.processors.player_summaries import PlayerSummariesProcessor
from src.ingestion.processors.players import PlayersProcessor
from src.ingestion.processors.triton_active_player_snapshots import (
    TritonActivePlayerSnapshotsProcessor,
)
from src.ingestion.processors.triton_bonus_catalog import TritonBonusCatalogProcessor
from src.ingestion.processors.withdraw_orders import WithdrawOrdersProcessor
from src.ingestion.triton_client import TritonAPIClient
from src.models.ingestion_job_status import IngestionJobStatus

logger = get_logger(__name__)

CRAWLER_PREFIX = "/api/partner/crawler"


@dataclass
class EndpointConfig:
    name: str
    url_path: str
    processor_class: type[BaseProcessor]
    extra_processors: tuple[type[BaseProcessor], ...] = field(default_factory=tuple)
    uses_time_range: bool = False
    lookback_minutes: int = 60
    queue: str = "ingestion"


ENDPOINT_REGISTRY: dict[str, EndpointConfig] = {
    "betlist": EndpointConfig(
        name="betlist",
        url_path=f"{CRAWLER_PREFIX}/betlist",
        processor_class=BetLogsProcessor,
        uses_time_range=True,
        lookback_minutes=settings.ingestion_default_betlist_lookback_minutes,
        queue="bet_logs",
    ),
    "deposits": EndpointConfig(
        name="deposits",
        url_path=f"{CRAWLER_PREFIX}/deposits",
        processor_class=DepositOrdersProcessor,
        uses_time_range=True,
        lookback_minutes=120,
    ),
    "withdrawals": EndpointConfig(
        name="withdrawals",
        url_path=f"{CRAWLER_PREFIX}/withdrawals",
        processor_class=WithdrawOrdersProcessor,
        uses_time_range=True,
        lookback_minutes=120,
    ),
    "bonus_orders": EndpointConfig(
        name="bonus_orders",
        url_path=f"{CRAWLER_PREFIX}/bonus_orders",
        processor_class=BonusOrdersProcessor,
        uses_time_range=False,
    ),
    "bonus_catalog": EndpointConfig(
        name="bonus_catalog",
        url_path=f"{CRAWLER_PREFIX}/bonus",
        processor_class=TritonBonusCatalogProcessor,
        uses_time_range=False,
    ),
    "active_players": EndpointConfig(
        name="active_players",
        url_path=f"{CRAWLER_PREFIX}/active_players",
        processor_class=TritonActivePlayerSnapshotsProcessor,
        extra_processors=(LastActivePlayersProcessor,),
        uses_time_range=True,
        lookback_minutes=240,
    ),
    "ip_logs": EndpointConfig(
        name="ip_logs",
        url_path=f"{CRAWLER_PREFIX}/ip_logs",
        processor_class=PlayerLoginIpLogsProcessor,
        uses_time_range=False,
    ),
    "last_login_players": EndpointConfig(
        name="last_login_players",
        url_path=f"{CRAWLER_PREFIX}/last_login_players",
        processor_class=LastLoginPlayersProcessor,
        uses_time_range=False,
    ),
    "member_bank_cards": EndpointConfig(
        name="member_bank_cards",
        url_path=f"{CRAWLER_PREFIX}/member_bank_cards",
        processor_class=PlayerBankCardsProcessor,
        uses_time_range=True,
        lookback_minutes=1440,
    ),
    "member_summaries": EndpointConfig(
        name="member_summaries",
        url_path=f"{CRAWLER_PREFIX}/member_summaries",
        processor_class=PlayerSummariesProcessor,
        uses_time_range=False,
    ),
    "members_data": EndpointConfig(
        name="members_data",
        url_path=f"{CRAWLER_PREFIX}/members_data",
        processor_class=PlayersProcessor,
        uses_time_range=False,
    ),
}

TRIGGERABLE_JOBS = list(ENDPOINT_REGISTRY.keys())


class IngestionService:
    def __init__(self) -> None:
        self.client = TritonAPIClient()
        self._running_jobs: set[str] = set()
        self._use_fresh_session = False

    def _session_ctx(self):
        return get_session_context_fresh() if self._use_fresh_session else get_session_context()

    async def _update_job_status(
        self,
        job_id: str,
        endpoint_name: str,
        result: ProcessingResult | None = None,
        error: str | None = None,
    ) -> None:
        now = datetime.now(timezone.utc)
        try:
            async with self._session_ctx() as session:
                if error:
                    stmt = insert(IngestionJobStatus).values(
                        job_id=job_id,
                        endpoint_name=endpoint_name,
                        last_run_at=now,
                        status="failed",
                        last_error=(error[:2000] if error else None),
                        last_success_at=None,
                        records_fetched=0,
                        records_inserted=0,
                        records_skipped=0,
                        consecutive_failures=1,
                    )
                    stmt = stmt.on_conflict_do_update(
                        index_elements=["job_id"],
                        set_={
                            "endpoint_name": endpoint_name,
                            "last_run_at": now,
                            "status": "failed",
                            "last_error": error[:2000] if error else None,
                            "records_fetched": 0,
                            "records_inserted": 0,
                            "records_skipped": 0,
                            "consecutive_failures": IngestionJobStatus.consecutive_failures + 1,
                        },
                    )
                else:
                    stmt = insert(IngestionJobStatus).values(
                        job_id=job_id,
                        endpoint_name=endpoint_name,
                        last_run_at=now,
                        status="success",
                        last_error=None,
                        last_success_at=now,
                        records_fetched=result.total if result else 0,
                        records_inserted=result.inserted if result else 0,
                        records_skipped=result.skipped if result else 0,
                        consecutive_failures=0,
                    )
                    stmt = stmt.on_conflict_do_update(
                        index_elements=["job_id"],
                        set_={
                            "endpoint_name": endpoint_name,
                            "last_run_at": now,
                            "status": "success",
                            "last_error": None,
                            "last_success_at": now,
                            "consecutive_failures": 0,
                            "records_fetched": result.total if result else 0,
                            "records_inserted": result.inserted if result else 0,
                            "records_skipped": result.skipped if result else 0,
                        },
                    )
                await session.execute(stmt)
                await session.commit()
        except Exception as e:
            logger.error("Failed to update ingestion job status: %s", e)

    def _build_params(
        self,
        config: EndpointConfig,
        start_time: datetime | None,
        end_time: datetime | None,
    ) -> dict[str, Any]:
        params: dict[str, Any] = {"limit": settings.ingestion_default_limit}
        if config.uses_time_range:
            if start_time and end_time:
                params["start_time"] = self.client.format_query_dt(start_time)
                params["end_time"] = self.client.format_query_dt(end_time)
            else:
                extra = TritonAPIClient().rolling_window_params(config.lookback_minutes)
                params.update(extra)
        return params

    async def ingest_endpoint(
        self,
        endpoint_name: str,
        start_time: datetime | None = None,
        end_time: datetime | None = None,
    ) -> ProcessingResult:
        """Fetch and process one endpoint window.

        When ``ingestion_enabled`` is false, only rolling-window (scheduled)
        runs are skipped. Calls with both ``start_time`` and ``end_time`` set
        (historical backfill chunks) still run.
        """
        explicit_time_window = start_time is not None and end_time is not None
        if not settings.ingestion_enabled and not explicit_time_window:
            logger.info("ingestion disabled, skipping endpoint=%s", endpoint_name)
            return ProcessingResult(skipped=1, errors=["ingestion_disabled"])

        config = ENDPOINT_REGISTRY.get(endpoint_name)
        if not config:
            raise IngestionException(f"Unknown endpoint: {endpoint_name}", code="UNKNOWN_ENDPOINT")
        job_id = f"{endpoint_name}_ingestion"
        if job_id in self._running_jobs:
            logger.warning("Job already running job_id=%s", job_id)
            return ProcessingResult(skipped=1)
        self._running_jobs.add(job_id)
        combined = ProcessingResult()
        try:
            params = self._build_params(config, start_time, end_time)
            delay = settings.ingestion_request_delay_seconds
            records = await self.client.fetch_all_pages(
                config.url_path,
                params,
                page_size=settings.ingestion_batch_size,
                delay_seconds=delay,
            )
            if explicit_time_window and endpoint_name == "betlist":
                tz_name = settings.ingestion_timezone
                bounded_records: list[dict[str, Any]] = []
                for record in records:
                    record_time = parse_triton_datetime(record.get("bet_time"), tz_name)
                    if record_time is None:
                        continue
                    if start_time <= record_time < end_time:
                        bounded_records.append(record)
                records = bounded_records
            if not records:
                await self._update_job_status(job_id, endpoint_name, ProcessingResult(total=0))
                return ProcessingResult(total=0)

            async with self._session_ctx() as session:
                batch_size = settings.ingestion_batch_size
                for i in range(0, len(records), batch_size):
                    batch = records[i : i + batch_size]
                    for proc_factory in (config.processor_class, *config.extra_processors):
                        processor = proc_factory(session)
                        part = await processor.process(batch)
                        combined = combined + part
            await self._update_job_status(job_id, endpoint_name, combined)
            return combined
        except Exception as e:
            logger.exception("ingest_endpoint failed endpoint=%s", endpoint_name)
            await self._update_job_status(job_id, endpoint_name, error=str(e))
            raise IngestionException(str(e), code="INGESTION_ERROR", details={"endpoint": endpoint_name}) from e
        finally:
            self._running_jobs.discard(job_id)

    async def backfill_endpoint(
        self,
        endpoint_name: str,
        start_time: datetime,
        end_time: datetime,
        chunk_hours: int = 2,
    ) -> tuple[ProcessingResult, dict[str, Any]]:
        """Chunk [start_time, end_time] into windows and ingest sequentially."""
        total_res = ProcessingResult()
        meta: dict[str, Any] = {"chunks": 0, "endpoint": endpoint_name}
        cur = start_time
        while cur < end_time:
            chunk_end = min(cur + timedelta(hours=chunk_hours), end_time)
            part = await self.ingest_endpoint(endpoint_name, cur, chunk_end)
            total_res = total_res + part
            meta["chunks"] += 1
            cur = chunk_end
            await asyncio.sleep(settings.ingestion_request_delay_seconds)
        return total_res, meta


_ingestion_service: IngestionService | None = None


def get_ingestion_service() -> IngestionService:
    global _ingestion_service
    if _ingestion_service is None:
        _ingestion_service = IngestionService()
    return _ingestion_service
