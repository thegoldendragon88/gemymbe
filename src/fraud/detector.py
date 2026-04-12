"""DuckDB-based fraud detection: paired opposite bets."""

from datetime import datetime, timezone
from decimal import Decimal
from typing import Any

import duckdb
import pandas as pd

from src.core.config import Settings
from src.core.logging import get_logger
from src.fraud.utils import generate_detection_id

logger = get_logger(__name__)


class FraudDetector:
    # Join on second-truncated bet_time and rounded stake so Triton/ingestion parity
    # matches ByteHouse-style rows (per-second timestamps, 2dp stakes). Exact equality
    # often misses pairs when each leg has different subsecond bet_time or float noise.
    FRAUD_QUERY = """
    SELECT
        bl1.player_account as player_1,
        bl2.player_account as player_2,
        bl1.bet_time,
        bl1.game_provider,
        bl1.game_category,
        bl1.game_name,
        bl1.stake_amount,
        bl1.bet_id,
        bl1.match_id,
        bl1.game_result as player_1_result,
        bl2.game_result as player_2_result,
        bl1.payout_amount as player_1_payout,
        bl2.payout_amount as player_2_payout
    FROM bet_logs bl1
    INNER JOIN bet_logs bl2 ON (
        bl2.game_category != 'egame'
        AND date_trunc('second', bl1.bet_time) = date_trunc('second', bl2.bet_time)
        AND bl2.game_name = bl1.game_name
        AND (
            bl2.bet_id = bl1.bet_id
            OR (bl2.match_id IS NOT NULL AND bl2.match_id = bl1.match_id)
        )
        AND round(cast(bl1.stake_amount AS DECIMAL(18, 4)), 2)
            = round(cast(bl2.stake_amount AS DECIMAL(18, 4)), 2)
        AND bl2.player_account != bl1.player_account
        AND bl1.player_account < bl2.player_account
        AND (
            (bl1.game_result = 'win' AND bl2.game_result = 'lost')
            OR
            (bl1.game_result = 'lost' AND bl2.game_result = 'win')
        )
    )
    WHERE
        bl1.game_category != 'egame'
    """

    DETECTION_RULE = "paired_opposite_bets"

    def __init__(self, settings: Settings) -> None:
        self.settings = settings

    def find_paired_bets(self, records: list[dict[str, Any]]) -> list[dict[str, Any]]:
        if not records:
            return []

        logger.info("Starting fraud detection, record_count=%d", len(records))

        try:
            df = pd.DataFrame(records)
            if "bet_time" in df.columns:
                df["bet_time"] = pd.to_datetime(df["bet_time"], utc=True)

            required_cols = [
                "player_account", "bet_time", "game_provider", "game_category",
                "game_name", "stake_amount", "bet_id", "match_id",
                "game_result", "payout_amount",
            ]
            missing = [c for c in required_cols if c not in df.columns]
            if missing:
                logger.error("Missing required columns: %s", missing)
                return []

            conn = duckdb.connect(":memory:")
            conn.execute(f"SET threads TO {self.settings.duckdb_threads}")
            conn.execute(f"SET memory_limit='{self.settings.duckdb_memory_limit}'")
            conn.register("bet_logs", df)

            result_df = conn.execute(self.FRAUD_QUERY).fetchdf()
            conn.close()

            if result_df.empty:
                logger.info("No fraud pairs detected")
                return []

            detected = self._prepare_detection_results(result_df)
            logger.info("Fraud detection completed, pairs_detected=%d", len(detected))
            return detected

        except Exception:
            logger.exception("Fraud detection failed")
            raise

    def _prepare_detection_results(self, result_df: pd.DataFrame) -> list[dict[str, Any]]:
        detected_at = datetime.now(timezone.utc)
        results = []

        for _, row in result_df.iterrows():
            bet_time = row["bet_time"]
            if isinstance(bet_time, str):
                bet_time = datetime.fromisoformat(bet_time)

            detection_id = generate_detection_id(
                player_1=str(row["player_1"]),
                player_2=str(row["player_2"]),
                bet_time=bet_time,
                bet_id=str(row["bet_id"]),
                match_id=str(row["match_id"]) if row["match_id"] else None,
            )

            results.append({
                "detection_id": detection_id,
                "detected_at": detected_at,
                "player_1": str(row["player_1"]),
                "player_2": str(row["player_2"]),
                "bet_time": bet_time,
                "game_provider": str(row["game_provider"]),
                "game_category": str(row["game_category"]),
                "game_name": str(row["game_name"]),
                "stake_amount": Decimal(str(row["stake_amount"])),
                "bet_id": str(row["bet_id"]),
                "match_id": str(row["match_id"]) if row["match_id"] else None,
                "player_1_result": str(row["player_1_result"]),
                "player_2_result": str(row["player_2_result"]),
                "player_1_payout": Decimal(str(row["player_1_payout"])),
                "player_2_payout": Decimal(str(row["player_2_payout"])),
                "detection_rule": self.DETECTION_RULE,
            })

        return results
