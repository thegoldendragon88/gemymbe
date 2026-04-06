"""Last login (Triton last_login_players → analytics.last_login_players)."""

from datetime import datetime

from sqlalchemy import BigInteger, DateTime, UniqueConstraint
from sqlalchemy.orm import Mapped, mapped_column

from src.models.base import Base, TimestampMixin


class LastLoginPlayer(Base, TimestampMixin):
    __tablename__ = "last_login_players"

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True, autoincrement=True)
    player_id: Mapped[int] = mapped_column(BigInteger, nullable=False, index=True)
    current_sign_in_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, index=True)

    __table_args__ = (
        UniqueConstraint("player_id", name="uq_last_login_players_player_id"),
        {"comment": "Last login from Triton", "schema": "analytics"},
    )
