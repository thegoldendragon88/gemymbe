"""Per-member rollups (Triton member_summaries → analytics.player_summaries)."""

from datetime import datetime
from decimal import Decimal

from sqlalchemy import BigInteger, DateTime, Integer, Numeric, String, UniqueConstraint
from sqlalchemy.orm import Mapped, mapped_column

from src.models.base import Base, TimestampMixin


class PlayerSummary(Base, TimestampMixin):
    __tablename__ = "player_summaries"

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True, autoincrement=True)
    player_id: Mapped[int] = mapped_column(BigInteger, nullable=False, index=True)
    player_account: Mapped[str] = mapped_column(String(100), nullable=False, index=True)
    player_wallet_status: Mapped[str | None] = mapped_column(String(30), nullable=True)
    main_wallet_balance: Mapped[Decimal | None] = mapped_column(Numeric(18, 2), nullable=True)
    past_net_winning_amount: Mapped[Decimal | None] = mapped_column(Numeric(18, 2), nullable=True)
    today_net_winning_amount: Mapped[Decimal | None] = mapped_column(Numeric(18, 2), nullable=True)
    past_valid_amount: Mapped[Decimal | None] = mapped_column(Numeric(18, 2), nullable=True)
    today_valid_amount: Mapped[Decimal | None] = mapped_column(Numeric(18, 2), nullable=True)
    total_deposit_order_count: Mapped[int | None] = mapped_column(Integer, nullable=True)
    total_deposit_amount: Mapped[Decimal | None] = mapped_column(Numeric(18, 2), nullable=True)
    total_withdrawal_amount: Mapped[Decimal | None] = mapped_column(
        Numeric(18, 2), nullable=True,
    )
    total_bonus_order_count: Mapped[int | None] = mapped_column(Integer, nullable=True)
    total_bonus_amount: Mapped[Decimal | None] = mapped_column(Numeric(18, 2), nullable=True)
    last_active_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True, index=True)

    __table_args__ = (
        UniqueConstraint("player_id", name="uq_player_summaries_player_id"),
        {"comment": "Member summaries from Triton", "schema": "analytics"},
    )
