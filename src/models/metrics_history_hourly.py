"""Pre-aggregated hourly metrics for metrics-history API."""

from datetime import datetime
from decimal import Decimal

from sqlalchemy import BigInteger, DateTime, Integer, Numeric, UniqueConstraint
from sqlalchemy.orm import Mapped, mapped_column

from src.models.base import Base, TimestampMixin


class MetricsHistoryHourly(Base, TimestampMixin):
    __tablename__ = "metrics_history_hourly"

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True, autoincrement=True)
    hour_bucket: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, index=True,
    )
    ggr: Mapped[Decimal] = mapped_column(
        Numeric(precision=18, scale=2), nullable=False, server_default="0",
    )
    register_count: Mapped[int] = mapped_column(
        Integer, nullable=False, server_default="0",
    )
    active_count: Mapped[int] = mapped_column(
        Integer, nullable=False, server_default="0",
    )
    online_count: Mapped[int] = mapped_column(
        Integer, nullable=False, server_default="0",
    )
    deposit_amount: Mapped[Decimal] = mapped_column(
        Numeric(precision=18, scale=2), nullable=False, server_default="0",
    )
    deposit_count: Mapped[int] = mapped_column(
        Integer, nullable=False, server_default="0",
    )
    withdrawal_amount: Mapped[Decimal] = mapped_column(
        Numeric(precision=18, scale=2), nullable=False, server_default="0",
    )
    withdrawal_count: Mapped[int] = mapped_column(
        Integer, nullable=False, server_default="0",
    )
    bonus_amount: Mapped[Decimal] = mapped_column(
        Numeric(precision=18, scale=2), nullable=False, server_default="0",
    )
    bonus_count: Mapped[int] = mapped_column(
        Integer, nullable=False, server_default="0",
    )
    bonus_deposit_amount: Mapped[Decimal] = mapped_column(
        Numeric(precision=18, scale=2), nullable=False, server_default="0",
    )
    ngr: Mapped[Decimal] = mapped_column(
        Numeric(precision=18, scale=2), nullable=False, server_default="0",
    )
    total_stake_amount: Mapped[Decimal] = mapped_column(
        Numeric(precision=18, scale=2), nullable=False, server_default="0",
    )
    total_payout_amount: Mapped[Decimal] = mapped_column(
        Numeric(precision=18, scale=2), nullable=False, server_default="0",
    )
    total_bet_count: Mapped[int] = mapped_column(
        Integer, nullable=False, server_default="0",
    )
    computed_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False,
    )

    __table_args__ = (
        UniqueConstraint("hour_bucket", name="uq_metrics_history_hourly_hour_bucket"),
        {"comment": "Pre-aggregated hourly metrics for metrics-history API", "schema": "analytics"},
    )
