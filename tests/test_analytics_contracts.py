"""Contract-focused tests for legacy analytics endpoints."""

from __future__ import annotations

from datetime import datetime, timezone
from decimal import Decimal

import pytest

from src.analytics.upstream_operation_stats import OperationStatsDailySnapshot
from src.api.v1.routes import analytics as analytics_routes
from src.schemas.detected_bet_log import TimeRangePreset


@pytest.mark.anyio
async def test_kpis_aggregates_simulated_operation_stats(monkeypatch):
    async def fake_fetch_operation_stats_daily(*_args, **_kwargs):
        return [
            OperationStatsDailySnapshot(
                day="2026-04-21",
                register=10,
                active=8,
                online=4,
                deposit=Decimal("1000"),
                withdraw=Decimal("250"),
                bonus=Decimal("100"),
                turnover=Decimal("5000"),
                winloss=Decimal("600"),
                payout=Decimal("4400"),
                bet_count=30,
                deposit_count=12,
                withdrawal_count=6,
            ),
            OperationStatsDailySnapshot(
                day="2026-04-22",
                register=5,
                active=6,
                online=5,
                deposit=Decimal("500"),
                withdraw=Decimal("50"),
                bonus=Decimal("20"),
                turnover=Decimal("1000"),
                winloss=Decimal("120"),
                payout=Decimal("880"),
                bet_count=10,
                deposit_count=4,
                withdrawal_count=2,
            ),
        ]

    monkeypatch.setattr(
        analytics_routes,
        "_fetch_operation_stats_daily",
        fake_fetch_operation_stats_daily,
    )

    response = await analytics_routes.get_kpis(
        _api_key="x",
        session=None,
        time_range=TimeRangePreset.THIS_MONTH,
        date_from=None,
        date_to=None,
        user_type="all",
        currency=None,
    )
    assert response.metrics["gross_gaming_revenue"].value == 720.0
    assert response.metrics["total_deposit"].value == 1500.0
    assert response.metrics["betting_transaction_count"].value == 40
    assert response.metrics["online_players"].value == 5


@pytest.mark.anyio
async def test_funnel_uses_simulated_stage_fields(monkeypatch):
    async def fake_fetch_operation_stats_daily(*_args, **_kwargs):
        return [
            OperationStatsDailySnapshot(
                day="2026-04-20",
                register=3,
                first_deposit_users=2,
                active=2,
                withdrawal_players=1,
                repeat_deposit_users=1,
            ),
            OperationStatsDailySnapshot(
                day="2026-04-21",
                register=4,
                first_deposit_users=2,
                active=3,
                withdrawal_players=2,
                repeat_deposit_users=1,
            ),
        ]

    monkeypatch.setattr(
        analytics_routes,
        "_fetch_operation_stats_daily",
        fake_fetch_operation_stats_daily,
    )
    response = await analytics_routes.get_funnel(
        _api_key="x",
        session=None,
        time_range=TimeRangePreset.THIS_WEEK,
        date_from=None,
        date_to=None,
        user_type="all",
        currency=None,
    )
    assert [s.stage for s in response.stages] == [
        "Registered",
        "First Deposit",
        "Active",
        "Withdrawal",
        "Repeat Deposit",
    ]
    assert [s.count for s in response.stages] == [7, 4, 5, 3, 2]


@pytest.mark.anyio
async def test_metrics_history_daily_contract(monkeypatch):
    async def fake_cache_get(*_args, **_kwargs):
        return None

    async def fake_cache_set(*_args, **_kwargs):
        return True

    async def fake_fetch_metrics_daily_simulated(*_args, **_kwargs):
        return [
            {
                "date_time": datetime(2026, 4, 21, tzinfo=timezone.utc),
                "ggr": Decimal("10"),
                "register_count": 2,
                "active_count": 1,
                "online_count": 1,
                "deposit_amount": Decimal("100"),
                "deposit_count": 3,
                "withdrawal_amount": Decimal("10"),
                "withdrawal_count": 1,
                "bonus_amount": Decimal("1"),
                "bonus_count": 1,
                "bonus_deposit_amount": Decimal("0"),
                "ngr": Decimal("9"),
                "total_stake_amount": Decimal("30"),
                "total_payout_amount": Decimal("20"),
                "total_bet_count": 8,
            }
        ]

    monkeypatch.setattr(analytics_routes, "cache_get", fake_cache_get)
    monkeypatch.setattr(analytics_routes, "cache_set", fake_cache_set)
    monkeypatch.setattr(
        analytics_routes,
        "_fetch_metrics_daily_simulated",
        fake_fetch_metrics_daily_simulated,
    )

    response = await analytics_routes.get_metrics_history(
        _api_key="x",
        session=None,
        time_range=TimeRangePreset.THIS_WEEK,
        date_from=None,
        date_to=None,
        value_type="actual",
        user_type="all",
        currency=None,
    )
    assert response.data_source == "computed_daily_values"
    assert response.total_entries == 1
    assert response.summary is not None
    assert response.summary.deposit_count == 3
