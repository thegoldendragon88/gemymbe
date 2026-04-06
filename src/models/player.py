"""Players (Triton members_data → core.players)."""

from datetime import datetime
from decimal import Decimal

from sqlalchemy import BigInteger, DateTime, Integer, Numeric, String, UniqueConstraint
from sqlalchemy.orm import Mapped, mapped_column

from src.models.base import Base, TimestampMixin


class Player(Base, TimestampMixin):
    __tablename__ = "players"

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True, autoincrement=True)
    player_id: Mapped[int] = mapped_column(BigInteger, nullable=False, index=True)
    account: Mapped[str] = mapped_column(String(100), nullable=False, index=True)
    total_bet_amount: Mapped[Decimal | None] = mapped_column(Numeric(18, 2), nullable=True)
    total_payout_amount: Mapped[Decimal | None] = mapped_column(Numeric(18, 2), nullable=True)
    net_winning_amount: Mapped[Decimal | None] = mapped_column(Numeric(18, 2), nullable=True)
    bet_count: Mapped[int | None] = mapped_column(Integer, nullable=True)
    first_bet_time: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    last_active_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True, index=True)

    __table_args__ = (
        UniqueConstraint("player_id", name="uq_players_player_id"),
        {"comment": "Members from Triton members_data", "schema": "core"},
    )
