"""Betting transaction logs (Triton betlist → core.bet_logs)."""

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
)
from sqlalchemy.orm import Mapped, mapped_column

from src.models.base import Base, TimestampMixin


class BetLog(Base, TimestampMixin):
    __tablename__ = "bet_logs"

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True, autoincrement=True)
    transaction_id: Mapped[int] = mapped_column(BigInteger, nullable=False, index=True)
    game_provider: Mapped[str] = mapped_column(String(100), nullable=False, index=True)
    game_category: Mapped[str] = mapped_column(String(100), nullable=False, index=True)
    game_name: Mapped[str] = mapped_column(String(200), nullable=False)
    bet_time: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, index=True)
    player_account: Mapped[str] = mapped_column(String(100), nullable=False, index=True)
    stake_amount: Mapped[Decimal] = mapped_column(Numeric(18, 2), nullable=False)
    payout_amount: Mapped[Decimal] = mapped_column(Numeric(18, 2), nullable=False)
    net_winning_amount: Mapped[Decimal] = mapped_column(Numeric(18, 2), nullable=False)
    game_result: Mapped[str] = mapped_column(String(20), nullable=False, index=True)
    bet_id: Mapped[str] = mapped_column(String(100), nullable=False, index=True)
    match_id: Mapped[str | None] = mapped_column(String(100), nullable=True, index=True)
    confirmed_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, index=True)
    details: Mapped[str | None] = mapped_column(Text, nullable=True)

    __table_args__ = (
        UniqueConstraint("transaction_id", name="uq_bet_logs_transaction_id"),
        Index("ix_bet_logs_player_confirmed", "player_account", "confirmed_at"),
        Index("ix_bet_logs_bet_time_id", "bet_time", "id"),
        {"comment": "Bet logs from Triton crawler", "schema": "core"},
    )
