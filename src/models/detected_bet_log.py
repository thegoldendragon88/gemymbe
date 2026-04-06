"""Detected fraudulent bet pairs (core.detected_betlogs)."""

from datetime import datetime
from decimal import Decimal

from sqlalchemy import (
    BigInteger,
    DateTime,
    Index,
    Numeric,
    String,
    Text,
    UniqueConstraint,
    func,
)
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.orm import Mapped, mapped_column

from src.models.base import Base


class DetectedBetLog(Base):
    __tablename__ = "detected_betlogs"

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True, autoincrement=True)

    detection_id: Mapped[str] = mapped_column(
        String(64), nullable=False, unique=True, index=True,
    )
    detected_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now(), nullable=False, index=True,
    )

    player_1: Mapped[str] = mapped_column(String(100), nullable=False, index=True)
    player_2: Mapped[str] = mapped_column(String(100), nullable=False, index=True)

    bet_time: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, index=True,
    )
    game_provider: Mapped[str] = mapped_column(String(100), nullable=False, index=True)
    game_category: Mapped[str] = mapped_column(String(100), nullable=False, index=True)
    game_name: Mapped[str] = mapped_column(String(200), nullable=False)
    bet_id: Mapped[str] = mapped_column(String(100), nullable=False)
    match_id: Mapped[str | None] = mapped_column(String(100), nullable=True)

    player_1_result: Mapped[str] = mapped_column(String(20), nullable=False)
    player_2_result: Mapped[str] = mapped_column(String(20), nullable=False)
    stake_amount: Mapped[Decimal] = mapped_column(Numeric(18, 2), nullable=False)
    player_1_payout: Mapped[Decimal] = mapped_column(Numeric(18, 2), nullable=False)
    player_2_payout: Mapped[Decimal] = mapped_column(Numeric(18, 2), nullable=False)

    detection_rule: Mapped[str] = mapped_column(String(100), nullable=False)

    description: Mapped[str | None] = mapped_column(Text, nullable=True)
    description_generated_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True,
    )
    token_usage: Mapped[dict | None] = mapped_column(JSONB, nullable=True)

    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now(), nullable=False,
    )

    __table_args__ = (
        UniqueConstraint("detection_id", name="uq_detected_betlogs_detection_id"),
        Index("ix_detected_betlogs_players", "player_1", "player_2"),
        Index("ix_detected_betlogs_bet_time_id", "bet_time", "id"),
        Index("ix_detected_betlogs_detected_at_id", "detected_at", "id"),
        {"comment": "Detected fraudulent bet pairs", "schema": "core"},
    )
