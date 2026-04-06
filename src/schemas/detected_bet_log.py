"""Pydantic schemas for fraud detection API endpoints."""

from datetime import datetime
from decimal import Decimal
from enum import Enum

from pydantic import BaseModel, ConfigDict, Field


class TimeRangePreset(str, Enum):
    HOUR_1 = "1hr"
    HOUR_3 = "3hr"
    TODAY = "today"
    YESTERDAY = "yesterday"
    THIS_WEEK = "this_week"
    LAST_WEEK = "last_week"
    THIS_MONTH = "this_month"
    LAST_MONTH = "last_month"
    CUSTOM = "custom"


class DetectionLevelEnum(str, Enum):
    LEVEL_1 = "level_1"
    LEVEL_2 = "level_2"
    LEVEL_3 = "level_3"
    LEVEL_4 = "level_4"
    LEVEL_5 = "level_5"
    BLACKLISTED = "blacklisted"


class RiskLevelEnum(str, Enum):
    LOW = "low"
    MEDIUM = "medium"
    HIGH = "high"


# =========================================================================
# Detected Bet Log schemas
# =========================================================================


class DetectedBetLogResponse(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: int
    detection_id: str
    detected_at: datetime
    player_1: str
    player_2: str
    bet_time: datetime
    game_provider: str
    game_category: str
    game_name: str
    bet_id: str
    match_id: str | None = None
    player_1_result: str
    player_2_result: str
    stake_amount: Decimal
    player_1_payout: Decimal
    player_2_payout: Decimal
    detection_rule: str
    created_at: datetime


class DetectedBetLogListResponse(BaseModel):
    items: list[DetectedBetLogResponse] = Field(default_factory=list)
    total: int = Field(..., ge=0)
    page: int = Field(..., ge=1)
    page_size: int = Field(..., ge=1)
    total_pages: int = Field(..., ge=0)


# =========================================================================
# Detected Player schemas
# =========================================================================


class DetectedPlayerResponse(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: int
    player_account: str
    detection_level: int
    detection_level_label: str
    risk_level: str
    total_stake_amount: Decimal
    total_net_win: Decimal
    has_bonus_orders: bool
    bonus_order_count: int
    pending_withdrawal_amount: Decimal
    success_withdrawal_amount: Decimal
    ip_shared_with_detected: bool
    shared_ip_accounts: str | None = None
    detection_count: int
    first_detected_at: datetime | None = None
    last_detected_at: datetime | None = None
    classified_at: datetime
    is_blacklisted: bool
    created_at: datetime
    updated_at: datetime


class DetectedPlayerListResponse(BaseModel):
    items: list[DetectedPlayerResponse] = Field(default_factory=list)
    total: int = Field(..., ge=0)
    page: int = Field(..., ge=1)
    page_size: int = Field(..., ge=1)
    total_pages: int = Field(..., ge=0)


class BlacklistToggleRequest(BaseModel):
    is_blacklisted: bool


# =========================================================================
# Stats / metrics schemas
# =========================================================================


class TimePeriod(BaseModel):
    start: datetime
    end: datetime
    time_range: str | None = None


class MetricValue(BaseModel):
    value: float | int
    label: str
    format: str = "number"


class SummaryMetrics(BaseModel):
    detected: MetricValue
    confirmed: MetricValue
    blacklisted: MetricValue
    monitored: MetricValue
    multi_accounts: MetricValue
    high_bettors: MetricValue
    high_risk_active: MetricValue
    for_forfeiture_amount: MetricValue
    forfeited_amount: MetricValue
    unsolicited_forfeiture_amount: MetricValue
    withdrawn_amount: MetricValue
    games_detected: MetricValue
    total_deposit_amount: MetricValue
    total_withdrawn_amount: MetricValue


class RiskAssessment(BaseModel):
    level: str
    color: str
    pending_withdrawal_threshold: float = 150000
    withdrawn_amount_threshold: float = 100000


class LevelBreakdown(BaseModel):
    level_1_monitored: int
    level_2_3_confirmed: int
    level_4_blacklisted: int


class FlaggedTransaction(BaseModel):
    time: str
    timestamp: int
    level_1: int = 0
    level_2: int = 0
    level_3: int = 0
    level_4: int = 0
    total: int = 0


class FraudStatsResponse(BaseModel):
    time_period: TimePeriod
    metrics: dict[str, SummaryMetrics]
    risk_assessment: RiskAssessment
    level_breakdown: LevelBreakdown
    flagged_transactions: list[FlaggedTransaction] = Field(default_factory=list)


# =========================================================================
# Detected games
# =========================================================================


class DetectedGameItem(BaseModel):
    game_name: str
    amount: Decimal
    count: int


class DetectedGamesResponse(BaseModel):
    time_period: TimePeriod
    items: list[DetectedGameItem] = Field(default_factory=list)


# =========================================================================
# Flagged graph (time-series)
# =========================================================================


class FlaggedGraphInterval(BaseModel):
    timestamp: datetime
    accounts: int = 0
    ip_addresses: int = 0
    last_login_detected: int = 0
    pending_withdrawal_count: int = 0
    bank_cards: int = 0


class FlaggedGraphResponse(BaseModel):
    time_period: TimePeriod
    intervals: list[FlaggedGraphInterval] = Field(default_factory=list)


# =========================================================================
# Flagged deposit channels
# =========================================================================


class FlaggedChannelItem(BaseModel):
    channel: str
    amount: Decimal
    count: int


class FlaggedDepositChannelsResponse(BaseModel):
    time_period: TimePeriod
    items: list[FlaggedChannelItem] = Field(default_factory=list)


# =========================================================================
# Withdrawal transactions
# =========================================================================


class WithdrawalTransactionItem(BaseModel):
    order_number: str
    player_account: str
    player_id: int
    amount: Decimal
    fee: Decimal
    order_stats: str
    source_created_at: datetime | None = None
    transaction_at: datetime | None = None
    provider_name: str | None = None
    bank_item_type: str | None = None
    detection_level: int
    detection_level_label: str
    risk_level: str


class WithdrawalTransactionsResponse(BaseModel):
    time_period: TimePeriod | None = None
    items: list[WithdrawalTransactionItem] = Field(default_factory=list)
    total: int
    page: int
    page_size: int
    total_pages: int


# =========================================================================
# Game exception schemas
# =========================================================================


class GameExceptionCreate(BaseModel):
    game_name: str = Field(..., max_length=200, min_length=1)


class GameExceptionResponse(BaseModel):
    model_config = ConfigDict(from_attributes=True)
    id: int
    game_name: str
    created_at: datetime


class GameExceptionListResponse(BaseModel):
    items: list[GameExceptionResponse] = Field(default_factory=list)
    total: int = Field(..., ge=0)


# =========================================================================
# Flagged player details (OpenAI enriched)
# =========================================================================


class RuleConditions(BaseModel):
    identical_stake: bool
    same_game: bool
    same_table: bool
    same_timestamp: bool
    shared_ip: bool
    bonus_used: bool
    pending_withdrawal: bool
    stake_threshold: str


class Findings(BaseModel):
    game: str
    table: str
    stake_amount: Decimal
    bet_time: str
    players_involved: int


class FlaggedPlayerDetail(BaseModel):
    username: str
    game: str
    table: str
    stake_amount: Decimal
    bet_time: str
    bonus_used: bool
    pending_withdrawal: bool
    ip_shared: bool


class TokenUsage(BaseModel):
    input_tokens: int
    output_tokens: int
    total_tokens: int
    model: str


class RedirectInfo(BaseModel):
    button_label: str = "View Detected Betlog"
    url: str


class FlaggedPlayerDetailsResponse(BaseModel):
    detection_id: str
    fraud_level: int
    fraud_type: str
    risk_percentage: int
    confidence_percentage: int
    description: str
    rule_conditions: RuleConditions
    findings: Findings
    players: list[FlaggedPlayerDetail] = Field(default_factory=list)
    token_usage: TokenUsage
    redirect: RedirectInfo


class FlaggedPlayerDetailsListResponse(BaseModel):
    player_account: str
    detections: list[FlaggedPlayerDetailsResponse] = Field(default_factory=list)
