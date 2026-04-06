"""Promo catalog rows (Triton /bonus crawler — reference data)."""

from datetime import datetime
from decimal import Decimal

from sqlalchemy import BigInteger, DateTime, Integer, Numeric, String, Text, UniqueConstraint
from sqlalchemy.orm import Mapped, mapped_column

from src.models.base import Base, TimestampMixin


class TritonBonusCatalog(Base, TimestampMixin):
    __tablename__ = "triton_bonus_catalog"

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True, autoincrement=True)
    external_id: Mapped[int] = mapped_column(BigInteger, nullable=False, index=True)
    bonus_type: Mapped[int | None] = mapped_column(Integer, nullable=True)
    bonus_code: Mapped[str | None] = mapped_column(String(100), nullable=True, index=True)
    bonus_description: Mapped[str | None] = mapped_column(Text, nullable=True)
    min_deposit: Mapped[Decimal | None] = mapped_column(Numeric(18, 5), nullable=True)
    min_bonus_amount: Mapped[Decimal | None] = mapped_column(Numeric(18, 2), nullable=True)
    max_bonus_amount: Mapped[Decimal | None] = mapped_column(Numeric(18, 5), nullable=True)
    percentage_multiplier: Mapped[Decimal | None] = mapped_column(Numeric(18, 5), nullable=True)
    turnover_multiplier: Mapped[int | None] = mapped_column(Integer, nullable=True)
    source_created_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    campaigns_start_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    campaigns_end_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)

    __table_args__ = (
        UniqueConstraint("external_id", name="uq_triton_bonus_catalog_external_id"),
        {"comment": "Triton /bonus catalog", "schema": "core"},
    )
