"""Latest city per player (refreshed by market saturation task)."""

from datetime import datetime

from sqlalchemy import BigInteger, DateTime, String, UniqueConstraint
from sqlalchemy.orm import Mapped, mapped_column

from src.models.base import Base, TimestampMixin


class PlayerLatestCity(Base, TimestampMixin):
    __tablename__ = "player_latest_city"

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True, autoincrement=True)
    account: Mapped[str] = mapped_column(String(100), nullable=False, index=True)
    city: Mapped[str | None] = mapped_column(String(200), nullable=True, index=True)
    last_login_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True,
    )

    __table_args__ = (
        UniqueConstraint("account", name="uq_player_latest_city_account"),
        {"comment": "Latest city per player from login IP logs", "schema": "analytics"},
    )
