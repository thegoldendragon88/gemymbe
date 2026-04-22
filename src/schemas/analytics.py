"""
Pydantic schemas for KPI analytics API.

Reuses TimePeriod, TimeRangePreset from detected_bet_log.
"""

from datetime import date, datetime
from decimal import Decimal
from typing import Literal

from pydantic import BaseModel, Field

from src.schemas.detected_bet_log import TimePeriod, TimeRangePreset

ANALYTICS_TIME_RANGE_VALUES = [
    "1hr",
    "3hr",
    "today",
    "yesterday",
    "this_week",
    "last_week",
    "this_month",
    "last_month",
    "custom",
]
DEFAULT_ANALYTICS_TIME_RANGE = TimeRangePreset.THIS_MONTH

# Amount ranges for Deposit/Withdrawal Amount Range Table reports
AMOUNT_RANGES = [
    ("Below P200", None, 200),
    ("P200 - P300", 200, 300),
    ("P300 - P400", 300, 400),
    ("P400 - P500", 400, 500),
    ("P500 - P1,000", 500, 1000),
    ("P1,000 - P2,000", 1000, 2000),
    ("P2,000 - P3,000", 2000, 3000),
    ("P3,000 - P5,000", 3000, 5000),
    ("P5,000 - P10,000", 5000, 10000),
    ("P10,000 - P15,000", 10000, 15000),
]


class AnalyticsBackfillRequest(BaseModel):
    """Request body for analytics backfill."""

    start_date: date = Field(
        ..., description="Start of backfill range (YYYY-MM-DD)"
    )
    end_date: date = Field(
        ..., description="End of backfill range (YYYY-MM-DD)"
    )
    tables: list[str] = Field(
        default=[
            "bet_log_5min_rollup",
            "market_saturation",
            "top_snapshots",
            "metrics_hourly",
        ],
        description=(
            "Tables: bet_log_5min_rollup, market_saturation, top_snapshots, metrics_hourly "
            "(no kpi_snapshot / operation_stats pipeline)"
        ),
    )
    run_async: bool = Field(
        default=False,
        description="If true, run in background and return immediately",
    )


class AnalyticsBackfillResponse(BaseModel):
    """Response for analytics backfill."""

    status: str = Field(..., description="completed or running")
    message: str = Field(..., description="Status message")
    result: dict | None = Field(default=None, description="Backfill result details")


class TimeSeriesDataPoint(BaseModel):
    """Single day data point for time-series charts."""

    day: str = Field(..., description="Date YYYY-MM-DD")
    registrations: int | None = Field(default=None, description="New user count")
    first_time_deposits: int | None = Field(default=None, description="First deposit user count")
    deposit_amount: float | None = Field(default=None, description="Total deposit amount")
    withdrawal_amount: float | None = Field(default=None, description="Total withdrawal amount")
    active_players: int | None = Field(default=None, description="Active player count")
    online_players: int | None = Field(default=None, description="Online player count")
    by_channel: dict[str, float] | None = Field(
        default=None, description="Amounts by channel (e.g. GCASH, PAYMAYA)"
    )
    deposit_by_channel: dict[str, float] | None = Field(
        default=None, description="Deposit amounts by channel"
    )
    withdrawal_by_channel: dict[str, float] | None = Field(
        default=None, description="Withdrawal amounts by channel"
    )


class TimeSeriesResponse(BaseModel):
    """Response for GET /analytics/time-series."""

    metric: str = Field(..., description="Requested metric type")
    data: list[TimeSeriesDataPoint] = Field(..., description="Daily data points")


class FunnelStage(BaseModel):
    """Single funnel stage with count."""

    stage: str = Field(..., description="Stage name")
    count: int = Field(..., description="Player count at this stage")


class FunnelResponse(BaseModel):
    """Response for GET /analytics/funnel."""

    stages: list[FunnelStage] = Field(..., description="Funnel stages in order")
    date_from: str = Field(..., description="Range start YYYY-MM-DD")
    date_to: str = Field(..., description="Range end YYYY-MM-DD")


class KPIMetric(BaseModel):
    """Single KPI metric with value, label, and format."""

    value: float | int | Decimal = Field(..., description="Metric value")
    label: str = Field(..., description="Display label")
    format: str = Field(
        default="number",
        description="Format: number or currency",
    )


class KPIsResponse(BaseModel):
    """Response for GET /analytics/kpis."""

    time_period: TimePeriod = Field(..., description="Time period information")
    computed_at: datetime = Field(..., description="When snapshot was computed")
    metrics: dict[str, KPIMetric] = Field(
        ...,
        description="KPI metrics keyed by metric name",
    )


class ChannelBreakdown(BaseModel):
    """Single channel with amount and percentage."""

    channel: str = Field(..., description="Channel name")
    amount: float = Field(..., description="Total amount")
    count: int = Field(..., description="Transaction count")
    percentage: float = Field(..., description="Share of total")


class ProviderBreakdown(BaseModel):
    """Single provider with amount and percentage."""

    provider: str = Field(..., description="Provider name")
    amount: float = Field(..., description="Total amount")
    count: int = Field(..., description="Transaction count")
    percentage: float = Field(..., description="Share of total")


class ChannelsDepositsResponse(BaseModel):
    """Response for GET /analytics/channels/deposits with channels and providers."""

    channels: list[ChannelBreakdown] = Field(
        ..., description="Breakdown by payment method (channel)"
    )
    providers: list[ProviderBreakdown] = Field(
        ..., description="Breakdown by payment channel (provider)"
    )
    total_amount: float = Field(..., description="Total amount")
    total_count: int = Field(..., description="Total transaction count")


class AmountRangeRow(BaseModel):
    """Single row in amount range table."""

    amount_range: str = Field(
        ...,
        description="Range label e.g. 'Below P200', 'P200 - P300'",
    )
    total_amount: float = Field(
        ...,
        description="Sum of amounts in this range",
    )
    total_transaction_count: int = Field(
        ...,
        description="Number of transactions in this range",
    )


class AmountRangeSection(BaseModel):
    """Deposit or withdrawal amount range breakdown."""

    rows: list[AmountRangeRow] = Field(
        ...,
        description="Rows ordered by range",
    )
    grand_total_amount: float = Field(
        ...,
        description="Sum across all ranges",
    )
    grand_total_count: int = Field(
        ...,
        description="Total transaction count",
    )


class AmountRangeTablesResponse(BaseModel):
    """Response for GET /analytics/amount-range-tables."""

    time_period: TimePeriod = Field(...)
    deposits: AmountRangeSection = Field(...)
    withdrawals: AmountRangeSection = Field(...)
    generated_at: datetime = Field(...)


class DepositWithdrawalTimeSeriesPoint(BaseModel):
    """Single bucket data point for deposit/withdrawal time series."""

    bucket: str = Field(
        ...,
        description="Time bucket: YYYY-MM-DD for daily, YYYY-MM-DDTHH:00 for hourly (ISO format)",
    )
    amounts: dict[str, float] = Field(
        default_factory=dict,
        description="Amount per category (e.g. Gcash: 1300000, Maya: 350000)",
    )


class DepositWithdrawalTimeSeriesResponse(BaseModel):
    """Response for deposit/withdrawal time series report."""

    transaction_type: Literal["deposit", "withdrawal"] = Field(
        ..., description="Which flow is reported"
    )
    breakdown_by: Literal["payment_channel", "payment_method"] = Field(
        ..., description="Grouping dimension"
    )
    granularity: Literal["hourly", "daily"] = Field(
        ...,
        description="Time bucket granularity used",
    )
    data: list[DepositWithdrawalTimeSeriesPoint] = Field(
        ..., description="Time-bucketed amounts by category"
    )
    time_range_start: str = Field(..., description="Range start (matches bucket format)")
    time_range_end: str = Field(..., description="Range end (matches bucket format)")


class MarketSaturationCity(BaseModel):
    """Active and registered counts per city."""

    city: str = Field(..., description="City name")
    active_count: int = Field(..., description="Active players (login in day)")
    registered_count: int = Field(
        ..., description="Registered players (first_bet in day)"
    )
    login_count: int = Field(
        ..., description="Total login events in day (by players in this city)"
    )
    activity_rate_percentage: float = Field(
        ...,
        description="active_count / total_players_in_city * 100",
    )


class MarketSaturationResponse(BaseModel):
    """Response for GET /analytics/market-saturation."""

    time_filter: str = Field(..., description="e.g. today, last_month")
    time_range_start: datetime = Field(..., description="Range start (Asia/Manila)")
    time_range_end: datetime = Field(..., description="Range end (Asia/Manila)")
    timezone: str = Field(default="PHT", description="Timezone identifier")
    day: str = Field(
        ...,
        description="Snapshot date YYYY-MM-DD (the day the data represents)",
    )
    cities: list[MarketSaturationCity] = Field(..., description="Counts per city")
    generated_at: datetime = Field(..., description="When response was generated")


class TopPlayerItem(BaseModel):
    """Single top player entry."""

    account: str = Field(..., description="Player account")
    net_winning: float = Field(..., description="Net win/loss (stake - payout)")
    rank: int = Field(..., description="Rank position")


class TopPlayersResponse(BaseModel):
    """Response for GET /analytics/top-players."""

    type: str = Field(..., description="winning or losing")
    players: list[TopPlayerItem] = Field(..., description="Ranked list")
    limit: int = Field(..., description="Limit applied")


class TopGameItem(BaseModel):
    """Single top game entry."""

    game_name: str = Field(..., description="Game name")
    player_count: int = Field(..., description="Distinct players")
    net_winning: float = Field(..., description="Net win/loss")
    rank: int = Field(..., description="Rank position")


class TopGamesResponse(BaseModel):
    """Response for GET /analytics/top-games."""

    games: list[TopGameItem] = Field(..., description="Ranked list")
    limit: int = Field(..., description="Limit applied")


class TopProviderItem(BaseModel):
    """Single top provider entry."""

    provider: str = Field(..., description="Provider name")
    player_count: int = Field(..., description="Distinct players")
    net_winning: float = Field(..., description="Net win/loss")
    rank: int = Field(..., description="Rank position")


class TopProvidersResponse(BaseModel):
    """Response for GET /analytics/top-providers."""

    providers: list[TopProviderItem] = Field(..., description="Ranked list")
    limit: int = Field(..., description="Limit applied")


class TopDepositorItem(BaseModel):
    """Single top depositor entry."""

    player_account: str = Field(..., description="Player account username")
    amount: float = Field(..., description="Total deposit amount")
    count: int = Field(..., description="Number of deposits")


class TopDepositorsResponse(BaseModel):
    """Response for GET /analytics/top-depositors."""

    time_period: TimePeriod = Field(...)
    rows: list[TopDepositorItem] = Field(..., description="Ranked list")
    page: int = Field(..., description="Current page number")
    limit: int = Field(..., description="Records per page")
    total: int = Field(..., description="Total number of depositors")
    total_pages: int = Field(..., description="Total number of pages")
    generated_at: datetime = Field(...)


class TopWithdrawerItem(BaseModel):
    """Single top withdrawer entry."""

    player_account: str = Field(..., description="Player account username")
    amount: float = Field(..., description="Total withdrawal amount")
    count: int = Field(..., description="Number of withdrawals")


class TopWithdrawersResponse(BaseModel):
    """Response for GET /analytics/top-withdrawers."""

    time_period: TimePeriod = Field(...)
    rows: list[TopWithdrawerItem] = Field(..., description="Ranked list")
    page: int = Field(..., description="Current page number")
    limit: int = Field(..., description="Records per page")
    total: int = Field(..., description="Total number of withdrawers")
    total_pages: int = Field(..., description="Total number of pages")
    generated_at: datetime = Field(...)


class TopProcessorItem(BaseModel):
    """Single top processor entry."""

    user_account: str = Field(..., description="Processor user account")
    count: int = Field(..., description="Number of transactions processed")
    amount: float = Field(..., description="Total amount processed")
    avg_time_minutes: float = Field(..., description="Average processing time in minutes")
    longest_delayed_hours: float = Field(..., description="Longest delay in hours")


class TopProcessorsResponse(BaseModel):
    """Response for GET /analytics/top-processors."""

    time_period: TimePeriod = Field(...)
    rows: list[TopProcessorItem] = Field(..., description="Ranked list")
    limit: int = Field(..., description="Limit applied")
    generated_at: datetime = Field(...)


class MetricsHistoryEntry(BaseModel):
    """Single time-bucket entry for metrics history."""

    date_time: datetime = Field(
        ...,
        description="ISO 8601 with timezone (e.g. 2026-03-03T00:00:00+08:00)",
    )
    ggr: Decimal = Field(..., description="Gross gaming revenue")
    register_count: int = Field(..., description="New registrations")
    active_count: int = Field(..., description="Active players")
    online_count: int = Field(..., description="Online players")
    deposit_amount: Decimal = Field(..., description="Total deposit amount")
    deposit_count: int = Field(..., description="Deposit transaction count")
    withdrawal_amount: Decimal = Field(..., description="Total withdrawal amount")
    withdrawal_count: int = Field(..., description="Withdrawal transaction count")
    bonus_amount: Decimal = Field(..., description="Total bonus amount")
    bonus_count: int = Field(..., description="Bonus transaction count")
    bonus_deposit_amount: Decimal = Field(
        default=Decimal("0"),
        description="Deposit bonus amount (0 if not available)",
    )
    ngr: Decimal = Field(..., description="Net gaming revenue (GGR - bonus)")
    total_stake_amount: Decimal = Field(..., description="Total stake amount")
    total_payout_amount: Decimal = Field(..., description="Total payout amount")
    total_bet_count: int = Field(..., description="Total bet count")


class MetricsHistoryMetadata(BaseModel):
    """Period totals for metrics history."""

    ggr: Decimal = Field(..., description="Gross gaming revenue")
    register: int = Field(..., description="Total registrations")
    active: int = Field(..., description="Total active players")
    online: int = Field(..., description="Total online players")
    deposit_amount: Decimal = Field(..., description="Total deposit amount")
    deposit_count: int = Field(..., description="Total deposit count")
    withdrawal_amount: Decimal = Field(..., description="Total withdrawal amount")
    withdrawal_count: int = Field(..., description="Total withdrawal count")
    bonus_amount: Decimal = Field(..., description="Total bonus amount")
    bonus_count: int = Field(..., description="Total bonus count")
    deposit_bonus_amount: Decimal = Field(
        default=Decimal("0"),
        description="Total deposit bonus amount",
    )
    ngr: Decimal = Field(..., description="Net gaming revenue")
    total_stake_amount: Decimal = Field(..., description="Total stake amount")
    total_payout_amount: Decimal = Field(..., description="Total payout amount")
    total_bet_count: int = Field(..., description="Total bet count")


class MetricsHistoryResponse(BaseModel):
    """Response for GET /analytics/metrics-history."""

    time_filter: str = Field(..., description="e.g. today, last_month")
    time_range_start: datetime = Field(..., description="Range start")
    time_range_end: datetime = Field(..., description="Range end")
    timezone: str = Field(default="PHT", description="Timezone identifier")
    data_source: str = Field(
        ...,
        description="computed_hr_values or computed_daily_values",
    )
    total_entries: int = Field(..., description="Number of entries")
    entries: list[MetricsHistoryEntry] = Field(..., description="Time-bucketed metrics")
    summary: MetricsHistoryMetadata | None = Field(
        default=None,
        description="Totals for Actual; null for Running",
    )
    metadata: MetricsHistoryMetadata = Field(
        ...,
        description="Period totals",
    )
    generated_at: datetime = Field(..., description="When response was generated")


class FinancialStatementSection(BaseModel):
    """Single section (deposits, withdrawals, bonuses, adjustments) with 6 KPIs."""

    total_amount: Decimal = Field(..., description="Total amount")
    count: int = Field(..., description="Transaction count")
    players_count: int = Field(..., description="Unique players")
    average_amount: Decimal = Field(..., description="Average amount per transaction")
    avg_processing_time_seconds: float = Field(
        ...,
        description="Average processing time in seconds (0 if none)",
    )
    max_processing_time_seconds: float = Field(
        ...,
        description="Max processing time in seconds (0 if none)",
    )


class FinancialStatementResponse(BaseModel):
    """Response for GET /analytics/financial-statements/summary."""

    time_filter: str = Field(..., description="e.g. today, last_month")
    time_range_start: datetime = Field(..., description="Range start")
    time_range_end: datetime = Field(..., description="Range end")
    timezone: str = Field(default="PHT", description="Timezone identifier")
    deposits: FinancialStatementSection | None = Field(
        default=None,
        description="Deposits section (None if filtered out)",
    )
    withdrawals: FinancialStatementSection | None = Field(
        default=None,
        description="Withdrawals section (None if filtered out)",
    )
    bonuses: FinancialStatementSection | None = Field(
        default=None,
        description="Bonuses section (None if filtered out)",
    )
    adjustments: FinancialStatementSection | None = Field(
        default=None,
        description="Adjustments section (None if filtered out)",
    )
    generated_at: datetime = Field(..., description="When response was generated")


class RadarChartMetric(BaseModel):
    """Single radar chart metric with amount and count."""

    amount: Decimal = Field(..., description="Total amount for this metric")
    count: int = Field(..., description="Transaction/bet count for this metric")


class RadarChartResponse(BaseModel):
    """Response for GET /analytics/radar-chart."""

    time_filter: str = Field(..., description="e.g. today, last_month")
    time_range_start: datetime = Field(..., description="Range start")
    time_range_end: datetime = Field(..., description="Range end")
    timezone: str = Field(default="PHT", description="Timezone identifier")
    deposit: RadarChartMetric = Field(..., description="Deposit amount and count")
    withdrawal: RadarChartMetric = Field(
        ..., description="Withdrawal amount and count"
    )
    bonuses: RadarChartMetric = Field(..., description="Bonus amount and count")
    stakes: RadarChartMetric = Field(
        ..., description="Stake amount and bet count"
    )
    payouts: RadarChartMetric = Field(..., description="Payout amount and count")
    ggr: RadarChartMetric = Field(..., description="GGR amount (count is 0)")
    generated_at: datetime = Field(..., description="When response was generated")
