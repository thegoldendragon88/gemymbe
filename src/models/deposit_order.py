"""Deposit orders (Triton deposits → core.deposit_orders)."""

from datetime import datetime
from decimal import Decimal

from sqlalchemy import BigInteger, DateTime, Index, Numeric, String, UniqueConstraint
from sqlalchemy.orm import Mapped, mapped_column

from src.models.base import Base, TimestampMixin


class DepositOrder(Base, TimestampMixin):
    __tablename__ = "deposit_orders"

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True, autoincrement=True)
    order_number: Mapped[str] = mapped_column(String(100), nullable=False, index=True)
    player_account: Mapped[str] = mapped_column(String(100), nullable=False, index=True)
    amount: Mapped[Decimal] = mapped_column(Numeric(18, 2), nullable=False)
    fee: Mapped[Decimal] = mapped_column(Numeric(18, 2), nullable=False, server_default="0")
    order_stats: Mapped[str] = mapped_column(String(30), nullable=False, index=True)
    source_created_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True, index=True)
    transaction_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    payment_channel: Mapped[str | None] = mapped_column(String(100), nullable=True, index=True)
    payment_method: Mapped[str | None] = mapped_column(String(100), nullable=True, index=True)
    auditor: Mapped[str | None] = mapped_column(String(200), nullable=True)

    __table_args__ = (
        UniqueConstraint("order_number", name="uq_deposit_orders_order_number"),
        Index("ix_deposit_orders_player_created", "player_account", "source_created_at"),
        {"comment": "Deposits from Triton", "schema": "core"},
    )
