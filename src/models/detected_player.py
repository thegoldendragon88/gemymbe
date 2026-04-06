"""Per-player fraud detection level and risk classification (core.detected_players)."""

from datetime import datetime
from decimal import Decimal

from sqlalchemy import (
    BigInteger,
    Boolean,
    DateTime,
    Index,
    Integer,
    Numeric,
    String,
    Text,
    UniqueConstraint,
    func,
)
from sqlalchemy.orm import Mapped, mapped_column

from src.models.base import Base, TimestampMixin


class DetectedPlayer(Base, TimestampMixin):
    __tablename__ = "detected_players"

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True, autoincrement=True)

    player_account: Mapped[str] = mapped_column(
        String(100), nullable=False, unique=True, index=True,
    )

    detection_level: Mapped[int] = mapped_column(Integer, nullable=False, index=True)
    detection_level_label: Mapped[str] = mapped_column(String(20), nullable=False, index=True)
    risk_level: Mapped[str] = mapped_column(String(10), nullable=False, index=True)

    total_stake_amount: Mapped[Decimal] = mapped_column(
        Numeric(18, 2), nullable=False, server_default="0",
    )
    total_net_win: Mapped[Decimal] = mapped_column(
        Numeric(18, 2), nullable=False, server_default="0",
    )

    has_bonus_orders: Mapped[bool] = mapped_column(Boolean, nullable=False, server_default="false")
    bonus_order_count: Mapped[int] = mapped_column(Integer, nullable=False, server_default="0")

    pending_withdrawal_amount: Mapped[Decimal] = mapped_column(
        Numeric(18, 2), nullable=False, server_default="0",
    )
    success_withdrawal_amount: Mapped[Decimal] = mapped_column(
        Numeric(18, 2), nullable=False, server_default="0",
    )

    ip_shared_with_detected: Mapped[bool] = mapped_column(
        Boolean, nullable=False, server_default="false",
    )
    shared_ip_accounts: Mapped[str | None] = mapped_column(Text, nullable=True)

    detection_count: Mapped[int] = mapped_column(Integer, nullable=False, server_default="0")
    first_detected_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True,
    )
    last_detected_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True,
    )
    classified_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now(), nullable=False,
    )

    is_blacklisted: Mapped[bool] = mapped_column(
        Boolean, nullable=False, server_default="false", index=True,
    )

    __table_args__ = (
        UniqueConstraint("player_account", name="uq_detected_players_player_account"),
        Index("ix_detected_players_level_risk", "detection_level", "risk_level"),
        Index("ix_detected_players_classified_at_id", "classified_at", "id"),
        {"comment": "Per-player fraud detection level and risk classification", "schema": "core"},
    )
