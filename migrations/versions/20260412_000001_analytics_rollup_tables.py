"""Analytics rollup tables: metrics_history_hourly, market_saturation, top snapshots, bet_log_5min_rollup, player_latest_city.

Revision ID: 20260412_000001
Revises: 20260404_000001
Create Date: 2026-04-12
"""

from typing import Sequence, Union

from alembic import op
from sqlalchemy import text

revision: str = "20260412_000001"
down_revision: Union[str, None] = "20260404_000001"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    bind = op.get_bind()
    op.execute(text("CREATE SCHEMA IF NOT EXISTS analytics"))

    from src.models.base import Base
    from src.models.bet_log_5min_rollup import BetLog5minRollup
    from src.models.market_saturation_daily import MarketSaturationDaily
    from src.models.metrics_history_hourly import MetricsHistoryHourly
    from src.models.player_latest_city import PlayerLatestCity
    from src.models.top_games_snapshot import TopGamesSnapshot
    from src.models.top_players_snapshot import TopPlayersSnapshot
    from src.models.top_providers_snapshot import TopProvidersSnapshot

    Base.metadata.create_all(
        bind=bind,
        tables=[
            MetricsHistoryHourly.__table__,
            MarketSaturationDaily.__table__,
            PlayerLatestCity.__table__,
            BetLog5minRollup.__table__,
            TopPlayersSnapshot.__table__,
            TopGamesSnapshot.__table__,
            TopProvidersSnapshot.__table__,
        ],
    )


def downgrade() -> None:
    op.execute(text("DROP TABLE IF EXISTS analytics.top_providers_snapshot CASCADE"))
    op.execute(text("DROP TABLE IF EXISTS analytics.top_games_snapshot CASCADE"))
    op.execute(text("DROP TABLE IF EXISTS analytics.top_players_snapshot CASCADE"))
    op.execute(text("DROP TABLE IF EXISTS analytics.bet_log_5min_rollup CASCADE"))
    op.execute(text("DROP TABLE IF EXISTS analytics.player_latest_city CASCADE"))
    op.execute(text("DROP TABLE IF EXISTS analytics.market_saturation_daily CASCADE"))
    op.execute(text("DROP TABLE IF EXISTS analytics.metrics_history_hourly CASCADE"))
