"""Payment methods (Triton member_bank_cards → core.player_bank_cards)."""

from datetime import datetime

from sqlalchemy import BigInteger, DateTime, Index, String, UniqueConstraint
from sqlalchemy.orm import Mapped, mapped_column

from src.models.base import Base, TimestampMixin


class PlayerBankCard(Base, TimestampMixin):
    __tablename__ = "player_bank_cards"

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True, autoincrement=True)
    player_id: Mapped[int] = mapped_column(BigInteger, nullable=False, index=True)
    player_account: Mapped[str] = mapped_column(String(100), nullable=False, index=True)
    bank_name: Mapped[str | None] = mapped_column(String(200), nullable=True)
    bank_account: Mapped[str] = mapped_column(String(100), nullable=False)
    bank_card_type: Mapped[str | None] = mapped_column(String(50), nullable=True, index=True)
    bank_card_created_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True, index=True)
    bank_card_approved_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)

    __table_args__ = (
        UniqueConstraint("player_id", "bank_account", name="uq_player_bank_cards_player_account"),
        Index("ix_player_bank_cards_player_created", "player_id", "bank_card_created_at"),
        {"comment": "Bank cards from Triton", "schema": "core"},
    )
