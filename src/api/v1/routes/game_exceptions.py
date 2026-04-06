"""CRUD for games exempt from fraud detection."""

from urllib.parse import unquote

from fastapi import APIRouter, Depends, HTTPException
from sqlalchemy import select
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncSession

from src.api.deps import verify_api_key
from src.db.postgres.session import get_async_session
from src.db.redis.cache import cache_delete_pattern
from src.fraud.game_exceptions import invalidate_cache
from src.models.game_exception import GameException
from src.schemas.detected_bet_log import (
    GameExceptionCreate,
    GameExceptionListResponse,
    GameExceptionResponse,
)

router = APIRouter(tags=["Fraud – Game Exceptions"])


@router.get("", response_model=GameExceptionListResponse)
async def list_game_exceptions(
    _api_key: str = Depends(verify_api_key),
    session: AsyncSession = Depends(get_async_session),
) -> GameExceptionListResponse:
    query = select(GameException).order_by(GameException.game_name)
    result = await session.execute(query)
    items = result.scalars().all()
    return GameExceptionListResponse(
        items=[GameExceptionResponse.model_validate(i) for i in items],
        total=len(items),
    )


@router.post("", response_model=GameExceptionResponse, status_code=201)
async def add_game_exception(
    body: GameExceptionCreate,
    _api_key: str = Depends(verify_api_key),
    session: AsyncSession = Depends(get_async_session),
) -> GameExceptionResponse:
    stmt = (
        insert(GameException)
        .values(game_name=body.game_name.strip())
        .on_conflict_do_nothing(index_elements=["game_name"])
    )
    await session.execute(stmt)
    await session.commit()

    row = await session.execute(
        select(GameException).where(GameException.game_name == body.game_name.strip())
    )
    ge = row.scalar_one_or_none()
    if ge is None:
        raise HTTPException(status_code=500, detail="Insert failed")

    invalidate_cache()
    await cache_delete_pattern("fraud:*")

    try:
        from src.fraud.tasks import reclassify_detected_players
        reclassify_detected_players.delay()
    except Exception:
        pass

    return GameExceptionResponse.model_validate(ge)


@router.delete("/{game_name}", status_code=204)
async def remove_game_exception(
    game_name: str,
    _api_key: str = Depends(verify_api_key),
    session: AsyncSession = Depends(get_async_session),
) -> None:
    decoded = unquote(game_name)
    result = await session.execute(
        select(GameException).where(GameException.game_name == decoded)
    )
    ge = result.scalar_one_or_none()
    if ge is None:
        raise HTTPException(status_code=404, detail="Game exception not found")

    await session.delete(ge)
    await session.commit()
    invalidate_cache()
    await cache_delete_pattern("fraud:*")

    try:
        from src.fraud.tasks import reclassify_detected_players
        reclassify_detected_players.delay()
    except Exception:
        pass
