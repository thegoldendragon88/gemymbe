"""ORM models (import side effects register metadata for Alembic)."""

from src.models.base import Base, TimestampMixin
from src.models.bet_log import BetLog
from src.models.bet_log_5min_rollup import BetLog5minRollup
from src.models.bonus_order import BonusOrder
from src.models.deposit_order import DepositOrder
from src.models.detected_bet_log import DetectedBetLog
from src.models.detected_player import DetectedPlayer
from src.models.game_exception import GameException
from src.models.ingestion_job_status import IngestionJobStatus
from src.models.last_active_player import LastActivePlayer
from src.models.market_saturation_daily import MarketSaturationDaily
from src.models.metrics_history_hourly import MetricsHistoryHourly
from src.models.last_login_player import LastLoginPlayer
from src.models.player import Player
from src.models.player_bank_card import PlayerBankCard
from src.models.player_login_ip_log import PlayerLoginIpLog
from src.models.player_latest_city import PlayerLatestCity
from src.models.player_summary import PlayerSummary
from src.models.triton_active_player_snapshot import TritonActivePlayerSnapshot
from src.models.top_games_snapshot import TopGamesSnapshot
from src.models.top_players_snapshot import TopPlayersSnapshot
from src.models.top_providers_snapshot import TopProvidersSnapshot
from src.models.triton_bonus_catalog import TritonBonusCatalog
from src.models.withdraw_order import WithdrawOrder

__all__ = [
    "Base",
    "TimestampMixin",
    "BetLog",
    "BetLog5minRollup",
    "BonusOrder",
    "DepositOrder",
    "DetectedBetLog",
    "DetectedPlayer",
    "GameException",
    "IngestionJobStatus",
    "LastActivePlayer",
    "MarketSaturationDaily",
    "MetricsHistoryHourly",
    "LastLoginPlayer",
    "Player",
    "PlayerBankCard",
    "PlayerLoginIpLog",
    "PlayerLatestCity",
    "PlayerSummary",
    "TritonActivePlayerSnapshot",
    "TopGamesSnapshot",
    "TopPlayersSnapshot",
    "TopProvidersSnapshot",
    "TritonBonusCatalog",
    "WithdrawOrder",
]
