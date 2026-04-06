"""Withdrawal orders (Triton withdrawals → core.withdraw_orders)."""

from datetime import datetime
from decimal import Decimal

from sqlalchemy import BigInteger, DateTime, Index, Numeric, String, Text, UniqueConstraint
from sqlalchemy.orm import Mapped, mapped_column

from src.models.base import Base, TimestampMixin


class WithdrawOrder(Base, TimestampMixin):
    __tablename__ = "withdraw_orders"

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True, autoincrement=True)
    order_number: Mapped[str] = mapped_column(String(100), nullable=False, index=True)
    player_account: Mapped[str] = mapped_column(String(100), nullable=False, index=True)
    player_id: Mapped[int] = mapped_column(BigInteger, nullable=False, index=True)
    amount: Mapped[Decimal] = mapped_column(Numeric(18, 2), nullable=False)
    fee: Mapped[Decimal] = mapped_column(Numeric(18, 2), nullable=False, server_default="0")
    order_stats: Mapped[str] = mapped_column(String(30), nullable=False, index=True)
    source_created_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True, index=True)
    transaction_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    provider_name: Mapped[str | None] = mapped_column(String(100), nullable=True, index=True)
    auditor: Mapped[str | None] = mapped_column(Text, nullable=True)
    bank_account: Mapped[str | None] = mapped_column(String(100), nullable=True)
    bank_item_type: Mapped[str | None] = mapped_column(String(50), nullable=True, index=True)

    __table_args__ = (
        UniqueConstraint("order_number", name="uq_withdraw_orders_order_number"),
        Index("ix_withdraw_orders_player_created", "player_id", "source_created_at"),
        {"comment": "Withdrawals from Triton", "schema": "core"},
    )
