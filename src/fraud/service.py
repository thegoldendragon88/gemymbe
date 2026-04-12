"""Fraud detection service: orchestration, state management, persistence."""

from datetime import datetime, timedelta, timezone
from typing import Any

from sqlalchemy import select, func, update
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncSession

from src.core.config import Settings, get_settings
from src.core.logging import get_logger
from src.db.postgres.session import get_session_context, get_session_context_fresh
from src.db.redis.client import get_redis_client
from src.fraud.detector import FraudDetector
from src.fraud.game_exceptions import get_exempt_game_names
from src.models.bet_log import BetLog
from src.models.detected_bet_log import DetectedBetLog
from src.models.detected_player import DetectedPlayer

logger = get_logger(__name__)

REDIS_KEY_LAST_RUN = "fraud:last_successful_run"
REDIS_KEY_LOCK = "fraud:detection_lock"
LOCK_TTL_SECONDS = 300


class ProcessingResult:
    def __init__(
        self,
        total: int = 0,
        inserted: int = 0,
        skipped: int = 0,
        failed: int = 0,
        errors: list[str] | None = None,
        classification: dict[str, Any] | None = None,
    ) -> None:
        self.total = total
        self.inserted = inserted
        self.skipped = skipped
        self.failed = failed
        self.errors = errors or []
        self.classification = classification

    def __add__(self, other: "ProcessingResult") -> "ProcessingResult":
        return ProcessingResult(
            total=self.total + other.total,
            inserted=self.inserted + other.inserted,
            skipped=self.skipped + other.skipped,
            failed=self.failed + other.failed,
            errors=self.errors + other.errors,
        )

    def to_dict(self) -> dict[str, Any]:
        result: dict[str, Any] = {
            "total": self.total,
            "inserted": self.inserted,
            "skipped": self.skipped,
            "failed": self.failed,
            "errors": self.errors[:10] if self.errors else [],
        }
        if self.classification:
            result["classification"] = self.classification
        return result


class FraudDetectionService:
    def __init__(self, settings: Settings | None = None) -> None:
        self.settings = settings or get_settings()
        self.detector = FraudDetector(self.settings)
        self._classifier = None  # lazy import
        self._is_running = False

    @property
    def is_running(self) -> bool:
        return self._is_running

    def _get_classifier(self):
        if self._classifier is None:
            from src.fraud.classifier import LevelClassifier
            self._classifier = LevelClassifier()
        return self._classifier

    async def detect_fraud(
        self,
        use_fresh_session: bool = False,
    ) -> ProcessingResult:
        if self._is_running:
            logger.warning("Fraud detection already running, skipping")
            return ProcessingResult(skipped=1)

        lock_acquired = await self._acquire_lock()
        if not lock_acquired:
            logger.warning("Could not acquire lock, another worker may be running")
            return ProcessingResult(skipped=1)

        self._is_running = True

        try:
            last_run = await self._get_last_run()

            lookback_minutes = self.settings.fraud_detection_lookback_minutes
            if last_run:
                start_time = last_run - timedelta(minutes=1)
            else:
                initial = self.settings.fraud_detection_initial_lookback_minutes
                window = max(lookback_minutes, initial)
                start_time = datetime.now(timezone.utc) - timedelta(minutes=window)
                logger.info(
                    "No fraud:last_successful_run in Redis; using initial window minutes=%s",
                    window,
                )

            end_time = datetime.now(timezone.utc)

            logger.info(
                "Starting fraud detection start=%s end=%s",
                start_time.isoformat(), end_time.isoformat(),
            )

            session_ctx = get_session_context_fresh() if use_fresh_session else get_session_context()
            async with session_ctx as session:
                records = await self._fetch_bet_logs(session, start_time, end_time)

                if not records:
                    logger.info("No records to analyze in time window")
                    await self._set_last_run(end_time)
                    return ProcessingResult(total=0)

                detected = self.detector.find_paired_bets(records)

                if not detected:
                    logger.info("No fraud pairs detected")
                    await self._set_last_run(end_time)
                    return ProcessingResult(total=len(records))

                result = await self._save_detections(session, detected)
                result.total = len(records)

                classification = await self._classify_detected_players(session, detected)
                result.classification = classification

                new_ids = getattr(result, "new_detection_ids", [])
                await self._generate_and_save_descriptions(session, detected, new_ids)

            await self._set_last_run(end_time)

            logger.info(
                "Fraud detection completed records=%d pairs=%d new=%d skipped=%d",
                result.total, result.inserted + result.skipped,
                result.inserted, result.skipped,
            )
            return result

        except Exception:
            logger.exception("Fraud detection failed")
            raise

        finally:
            self._is_running = False
            await self._release_lock()

    # ------------------------------------------------------------------
    # Data fetching
    # ------------------------------------------------------------------

    async def _fetch_bet_logs(
        self,
        session: AsyncSession,
        start_time: datetime,
        end_time: datetime,
    ) -> list[dict[str, Any]]:
        batch_size = self.settings.fraud_detection_batch_size
        query = (
            select(BetLog)
            .where(BetLog.bet_time >= start_time)
            .where(BetLog.bet_time <= end_time)
            .where(BetLog.game_category != "egame")
            .order_by(BetLog.bet_time)
            .limit(batch_size)
        )
        result = await session.execute(query)
        return [r.to_dict() for r in result.scalars().all()]

    # ------------------------------------------------------------------
    # Persistence (idempotent)
    # ------------------------------------------------------------------

    async def _save_detections(
        self,
        session: AsyncSession,
        detections: list[dict[str, Any]],
    ) -> ProcessingResult:
        if not detections:
            return ProcessingResult()

        try:
            detection_ids = [d["detection_id"] for d in detections]
            existing_result = await session.execute(
                select(DetectedBetLog.detection_id).where(
                    DetectedBetLog.detection_id.in_(detection_ids)
                )
            )
            existing_ids = {r[0] for r in existing_result.all()}

            stmt = insert(DetectedBetLog).values(detections)
            stmt = stmt.on_conflict_do_nothing(index_elements=["detection_id"])

            result = await session.execute(stmt)
            await session.commit()

            inserted = result.rowcount if result.rowcount else 0
            skipped = len(detections) - inserted

            new_ids = [d["detection_id"] for d in detections if d["detection_id"] not in existing_ids]

            logger.info("Saved detections total=%d inserted=%d skipped=%d", len(detections), inserted, skipped)

            result_obj = ProcessingResult(inserted=inserted, skipped=skipped)
            result_obj.new_detection_ids = new_ids  # type: ignore[attr-defined]
            return result_obj

        except Exception as e:
            await session.rollback()
            logger.error("Failed to save detections: %s", e)
            return ProcessingResult(failed=len(detections), errors=[str(e)])

    # ------------------------------------------------------------------
    # Classification
    # ------------------------------------------------------------------

    async def _classify_detected_players(
        self,
        session: AsyncSession,
        detections: list[dict[str, Any]],
    ) -> dict[str, Any]:
        exempt = await get_exempt_game_names(session)
        exempt_set = set(exempt) if exempt else set()

        accounts: set[str] = set()
        for det in detections:
            if exempt_set and det.get("game_name") in exempt_set:
                continue
            accounts.add(det["player_1"])
            accounts.add(det["player_2"])

        if not accounts:
            return {"total": 0, "classified": 0, "failed": 0}

        try:
            classifier = self._get_classifier()
            result = await classifier.classify_players(session, list(accounts))
            return result.to_dict()
        except Exception as e:
            logger.error("Player classification failed: %s", e)
            return {"total": len(accounts), "classified": 0, "failed": len(accounts), "error": str(e)}

    async def classify_all_players(self) -> dict[str, Any]:
        logger.info("Starting full player re-classification")
        async with get_session_context() as session:
            classifier = self._get_classifier()
            result = await classifier.classify_all(session)
        logger.info(
            "Full re-classification completed total=%d classified=%d failed=%d",
            result.total, result.classified, result.failed,
        )
        return result.to_dict()

    # ------------------------------------------------------------------
    # OpenAI descriptions
    # ------------------------------------------------------------------

    async def _generate_and_save_descriptions(
        self,
        session: AsyncSession,
        detections: list[dict[str, Any]],
        new_detection_ids: list[str],
    ) -> None:
        if not new_detection_ids:
            return

        from src.fraud.description import build_description_context
        from src.fraud.openai_service import generate_cross_betting_description

        accounts: set[str] = set()
        detection_by_id: dict[str, dict] = {}
        for det in detections:
            if det["detection_id"] in new_detection_ids:
                detection_by_id[det["detection_id"]] = det
                accounts.add(det["player_1"])
                accounts.add(det["player_2"])

        if not accounts:
            return

        dp_result = await session.execute(
            select(DetectedPlayer).where(DetectedPlayer.player_account.in_(list(accounts)))
        )
        dp_map = {dp.player_account: dp for dp in dp_result.scalars().all()}

        now = datetime.now(timezone.utc)

        for detection_id in new_detection_ids:
            det = detection_by_id.get(detection_id)
            if not det:
                continue

            dp1 = dp_map.get(det["player_1"])
            dp2 = dp_map.get(det["player_2"])

            try:
                context = build_description_context(det, dp1, dp2)
                description, token_usage = await generate_cross_betting_description(context)

                await session.execute(
                    update(DetectedBetLog)
                    .where(DetectedBetLog.detection_id == detection_id)
                    .values(
                        description=description,
                        description_generated_at=now,
                        token_usage=token_usage,
                    )
                )
                await session.commit()
            except Exception as e:
                logger.warning("Failed to generate description for %s: %s", detection_id, e)
                await session.rollback()

    # ------------------------------------------------------------------
    # Full scan (manual / historical)
    # ------------------------------------------------------------------

    async def scan_all(
        self,
        start_date: datetime | None = None,
        end_date: datetime | None = None,
        chunk_hours: float = 2.0,
        use_fresh_session: bool = False,
    ) -> ProcessingResult:
        if self._is_running:
            return ProcessingResult(skipped=1)

        self._is_running = True
        session_ctx = get_session_context_fresh() if use_fresh_session else get_session_context()
        try:
            async with session_ctx as session:
                if start_date is None:
                    start_date = await session.scalar(select(func.min(BetLog.bet_time)))
                    if start_date is None:
                        return ProcessingResult(total=0)
                if end_date is None:
                    end_date = datetime.now(timezone.utc)
                if start_date.tzinfo is None:
                    start_date = start_date.replace(tzinfo=timezone.utc)
                if end_date.tzinfo is None:
                    end_date = end_date.replace(tzinfo=timezone.utc)

                chunks = self._generate_time_chunks(start_date, end_date, chunk_hours)
                logger.info("Starting full fraud scan chunks=%d", len(chunks))

                total_result = ProcessingResult()
                for i, (chunk_start, chunk_end) in enumerate(chunks, 1):
                    try:
                        chunk_result = await self._scan_chunk(session, chunk_start, chunk_end)
                        total_result = total_result + chunk_result
                    except Exception as e:
                        logger.error("Chunk %d failed: %s", i, e)
                        total_result.failed += 1
                        total_result.errors.append(f"Chunk {i}: {e}")

                return total_result
        finally:
            self._is_running = False

    async def _scan_chunk(
        self,
        session: AsyncSession,
        start_time: datetime,
        end_time: datetime,
    ) -> ProcessingResult:
        query = (
            select(BetLog)
            .where(BetLog.bet_time >= start_time)
            .where(BetLog.bet_time < end_time)
            .where(BetLog.game_category != "egame")
            .order_by(BetLog.bet_time)
        )
        result = await session.execute(query)
        records = result.scalars().all()
        if not records:
            return ProcessingResult(total=0)

        record_dicts = [r.to_dict() for r in records]
        detected = self.detector.find_paired_bets(record_dicts)
        if not detected:
            return ProcessingResult(total=len(records))

        save_result = await self._save_detections(session, detected)
        save_result.total = len(records)

        classification = await self._classify_detected_players(session, detected)
        save_result.classification = classification

        new_ids = getattr(save_result, "new_detection_ids", [])
        await self._generate_and_save_descriptions(session, detected, new_ids)
        return save_result

    @staticmethod
    def _generate_time_chunks(
        start_time: datetime,
        end_time: datetime,
        chunk_hours: float = 2.0,
    ) -> list[tuple[datetime, datetime]]:
        chunks = []
        current = start_time
        delta = timedelta(hours=chunk_hours)
        while current < end_time:
            chunk_end = min(current + delta, end_time)
            chunks.append((current, chunk_end))
            current = chunk_end
        return chunks

    # ------------------------------------------------------------------
    # Redis state helpers
    # ------------------------------------------------------------------

    async def _get_last_run(self) -> datetime | None:
        try:
            r = get_redis_client()
            value = await r.get(REDIS_KEY_LAST_RUN)
            return datetime.fromisoformat(value) if value else None
        except Exception as e:
            logger.warning("Could not get last run from Redis: %s", e)
            return None

    async def _set_last_run(self, timestamp: datetime) -> None:
        try:
            r = get_redis_client()
            await r.set(REDIS_KEY_LAST_RUN, timestamp.isoformat())
        except Exception as e:
            logger.warning("Could not save last run to Redis: %s", e)

    async def _acquire_lock(self) -> bool:
        try:
            r = get_redis_client()
            acquired = await r.set(
                REDIS_KEY_LOCK,
                datetime.now(timezone.utc).isoformat(),
                nx=True,
                ex=LOCK_TTL_SECONDS,
            )
            return bool(acquired)
        except Exception as e:
            logger.warning("Could not acquire lock: %s", e)
            return True  # proceed if Redis unavailable

    async def _release_lock(self) -> None:
        try:
            r = get_redis_client()
            await r.delete(REDIS_KEY_LOCK)
        except Exception as e:
            logger.warning("Could not release lock: %s", e)

    # ------------------------------------------------------------------
    # Status
    # ------------------------------------------------------------------

    async def get_status(self) -> dict[str, Any]:
        last_run = await self._get_last_run()
        return {
            "is_running": self._is_running,
            "last_successful_run": last_run.isoformat() if last_run else None,
            "fraud_detection_enabled": self.settings.fraud_detection_enabled,
            "fraud_detection_interval": self.settings.fraud_detection_interval,
            "fraud_detection_lookback_minutes": self.settings.fraud_detection_lookback_minutes,
            "fraud_detection_initial_lookback_minutes": (
                self.settings.fraud_detection_initial_lookback_minutes
            ),
            "fraud_detection_batch_size": self.settings.fraud_detection_batch_size,
        }


_fraud_service: FraudDetectionService | None = None


def get_fraud_service() -> FraudDetectionService:
    global _fraud_service
    if _fraud_service is None:
        _fraud_service = FraudDetectionService()
    return _fraud_service
