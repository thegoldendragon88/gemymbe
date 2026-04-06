"""PostgreSQL connectivity helpers."""

from sqlalchemy import text

from src.core.logging import get_logger
from src.db.postgres.session import get_session_context

logger = get_logger(__name__)


async def check_connection() -> bool:
    try:
        async with get_session_context() as session:
            await session.execute(text("SELECT 1"))
        return True
    except Exception:
        logger.exception("Database health check failed")
        return False
