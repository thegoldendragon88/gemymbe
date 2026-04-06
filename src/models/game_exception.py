"""Games exempt from fraud detection (core.game_exceptions)."""

from datetime import datetime

from sqlalchemy import BigInteger, DateTime, String, func
from sqlalchemy.orm import Mapped, mapped_column

from src.models.base import Base


class GameException(Base):
    __tablename__ = "game_exceptions"
    __table_args__ = ({"schema": "core"},)

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True, autoincrement=True)
    game_name: Mapped[str] = mapped_column(
        String(200), nullable=False, unique=True, index=True,
    )
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now(), nullable=False,
    )
