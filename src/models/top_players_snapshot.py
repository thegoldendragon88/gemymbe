"""Precomputed top winning/losing players per period."""

from datetime import datetime
from decimal import Decimal

from sqlalchemy import BigInteger, DateTime, Integer, Numeric, String, UniqueConstraint
from sqlalchemy.orm import Mapped, mapped_column

from src.models.base import Base, TimestampMixin


class TopPlayersSnapshot(Base, TimestampMixin):
    __tablename__ = "top_players_snapshot"

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True, autoincrement=True)
    period: Mapped[str] = mapped_column(String(20), nullable=False, index=True)
    period_start_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    period_end_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    player_type: Mapped[str] = mapped_column(String(20), nullable=False)
    player_account: Mapped[str] = mapped_column(String(100), nullable=False)
    net_winning: Mapped[Decimal] = mapped_column(Numeric(precision=18, scale=2), nullable=False)
    rank: Mapped[int] = mapped_column(Integer, nullable=False)
    computed_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)

    __table_args__ = (
        UniqueConstraint(
            "period", "player_type", "rank",
            name="uq_top_players_snapshot_period_type_rank",
        ),
        {"comment": "Top players snapshot", "schema": "analytics"},
    )
