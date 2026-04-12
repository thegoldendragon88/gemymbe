"""Pre-aggregated 5-minute bet data per window, game, provider, player."""

from datetime import datetime
from decimal import Decimal

from sqlalchemy import DateTime, Index, Integer, Numeric, String
from sqlalchemy.orm import Mapped, mapped_column

from src.models.base import Base, TimestampMixin


class BetLog5minRollup(Base, TimestampMixin):
    __tablename__ = "bet_log_5min_rollup"

    window_start: Mapped[datetime] = mapped_column(DateTime(timezone=True), primary_key=True)
    game_name: Mapped[str] = mapped_column(String(200), primary_key=True)
    game_provider: Mapped[str] = mapped_column(String(100), primary_key=True)
    player_account: Mapped[str] = mapped_column(String(100), primary_key=True)
    stake_total: Mapped[Decimal] = mapped_column(Numeric(precision=18, scale=2), nullable=False)
    payout_total: Mapped[Decimal] = mapped_column(Numeric(precision=18, scale=2), nullable=False)
    bet_count: Mapped[int] = mapped_column(Integer, nullable=False)

    __table_args__ = (
        Index("ix_bet_log_5min_rollup_window_start", "window_start"),
        {"comment": "5-min bet rollup for top snapshots", "schema": "analytics"},
    )
