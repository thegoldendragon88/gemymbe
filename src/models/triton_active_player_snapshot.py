"""Full-row snapshot from Triton active_players (JSON payload for composite fields)."""

from datetime import datetime

from sqlalchemy import BigInteger, DateTime, String
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.orm import Mapped, mapped_column

from src.models.base import Base, TimestampMixin


class TritonActivePlayerSnapshot(Base, TimestampMixin):
    __tablename__ = "triton_active_player_snapshots"

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True, autoincrement=True)
    member_id: Mapped[int] = mapped_column(BigInteger, nullable=False, index=True, unique=True)
    member: Mapped[str] = mapped_column(String(100), nullable=False, index=True)
    lastlogin: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True, index=True)
    payload: Mapped[dict] = mapped_column(JSONB, nullable=False)

    __table_args__ = ({"comment": "Triton active_players raw + parsed lastlogin", "schema": "core"},)
