"""Login IP logs (Triton ip_logs → core.player_login_ip_logs)."""

from datetime import datetime

from sqlalchemy import BigInteger, DateTime, Index, String, UniqueConstraint
from sqlalchemy.orm import Mapped, mapped_column

from src.models.base import Base, TimestampMixin


class PlayerLoginIpLog(Base, TimestampMixin):
    __tablename__ = "player_login_ip_logs"

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True, autoincrement=True)
    external_id: Mapped[int] = mapped_column(BigInteger, nullable=False, index=True)
    player_id: Mapped[int] = mapped_column(BigInteger, nullable=False, index=True)
    account: Mapped[str] = mapped_column(String(100), nullable=False, index=True)
    ip: Mapped[str] = mapped_column(String(45), nullable=False, index=True)
    country: Mapped[str | None] = mapped_column(String(100), nullable=True, index=True)
    region: Mapped[str | None] = mapped_column(String(200), nullable=True)
    city: Mapped[str | None] = mapped_column(String(200), nullable=True)
    login_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True, index=True)

    __table_args__ = (
        UniqueConstraint("external_id", name="uq_player_login_ip_logs_external_id"),
        Index("ix_player_login_ip_logs_player_login", "player_id", "login_at"),
        {"comment": "IP logs from Triton", "schema": "core"},
    )
