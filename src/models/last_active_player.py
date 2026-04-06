"""Last active timestamps (derived from Triton active_players crawl)."""

from datetime import datetime

from sqlalchemy import BigInteger, DateTime, UniqueConstraint
from sqlalchemy.orm import Mapped, mapped_column

from src.models.base import Base, TimestampMixin


class LastActivePlayer(Base, TimestampMixin):
    __tablename__ = "last_active_players"

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True, autoincrement=True)
    player_id: Mapped[int] = mapped_column(BigInteger, nullable=False, index=True)
    last_active_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, index=True)

    __table_args__ = (
        UniqueConstraint("player_id", name="uq_last_active_players_player_id"),
        {"comment": "Last activity from Triton active_players", "schema": "analytics"},
    )
