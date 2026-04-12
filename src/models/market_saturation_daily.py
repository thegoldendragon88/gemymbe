"""Daily active/registered counts per city for market saturation map."""

from datetime import datetime

from sqlalchemy import BigInteger, DateTime, Float, Integer, String, UniqueConstraint
from sqlalchemy.orm import Mapped, mapped_column

from src.models.base import Base, TimestampMixin


class MarketSaturationDaily(Base, TimestampMixin):
    __tablename__ = "market_saturation_daily"

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True, autoincrement=True)
    day: Mapped[str] = mapped_column(String(10), nullable=False, index=True)
    city: Mapped[str] = mapped_column(
        String(200), nullable=False, index=True, server_default="Unknown",
    )
    active_count: Mapped[int] = mapped_column(
        Integer, nullable=False, server_default="0",
    )
    registered_count: Mapped[int] = mapped_column(
        Integer, nullable=False, server_default="0",
    )
    login_count: Mapped[int] = mapped_column(
        Integer, nullable=False, server_default="0",
    )
    activity_rate_percentage: Mapped[float] = mapped_column(
        Float, nullable=False, server_default="0",
    )
    computed_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False,
    )

    __table_args__ = (
        UniqueConstraint("day", "city", name="uq_market_saturation_daily_day_city"),
        {"comment": "Daily active/registered counts per city", "schema": "analytics"},
    )
