"""Compare old and new analytics APIs over a 30-day window."""

from __future__ import annotations

import argparse
import asyncio
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from typing import Any

import httpx


@dataclass(slots=True)
class ParityRow:
    endpoint: str
    metric: str
    legacy_value: Decimal
    new_value: Decimal

    @property
    def delta(self) -> Decimal:
        return self.new_value - self.legacy_value

    @property
    def delta_pct(self) -> Decimal:
        if self.legacy_value == 0:
            return Decimal("0") if self.new_value == 0 else Decimal("100")
        return (self.delta / self.legacy_value) * Decimal("100")


def _to_decimal(value: Any) -> Decimal:
    try:
        return Decimal(str(value or 0))
    except Exception:
        return Decimal("0")


async def _fetch_json(
    client: httpx.AsyncClient,
    base_url: str,
    path: str,
    params: dict[str, Any],
    api_key: str | None,
) -> dict[str, Any]:
    headers = {"X-API-Key": api_key} if api_key else {}
    response = await client.get(
        f"{base_url.rstrip('/')}{path}",
        params=params,
        headers=headers,
    )
    response.raise_for_status()
    return response.json()


async def run_parity(
    *,
    legacy_base_url: str,
    new_base_url: str,
    legacy_api_key: str | None,
    new_api_key: str | None,
    date_from: str,
    date_to: str,
) -> list[ParityRow]:
    rows: list[ParityRow] = []
    async with httpx.AsyncClient(timeout=30.0) as client:
        query = {
            "time_range": "custom",
            "date_from": date_from,
            "date_to": date_to,
        }

        legacy_kpis = await _fetch_json(
            client,
            legacy_base_url,
            "/api/v1/analytics/kpis",
            query,
            legacy_api_key,
        )
        new_kpis = await _fetch_json(
            client,
            new_base_url,
            "/api/v1/analytics/kpis",
            query,
            new_api_key,
        )
        metric_keys = [
            "gross_gaming_revenue",
            "total_deposit",
            "total_withdrawal",
            "active_players",
            "new_players",
            "betting_transaction_count",
        ]
        for key in metric_keys:
            rows.append(
                ParityRow(
                    endpoint="kpis",
                    metric=key,
                    legacy_value=_to_decimal(
                        legacy_kpis["metrics"][key]["value"]
                    ),
                    new_value=_to_decimal(new_kpis["metrics"][key]["value"]),
                )
            )

        legacy_funnel = await _fetch_json(
            client,
            legacy_base_url,
            "/api/v1/analytics/funnel",
            query,
            legacy_api_key,
        )
        new_funnel = await _fetch_json(
            client,
            new_base_url,
            "/api/v1/analytics/funnel",
            query,
            new_api_key,
        )
        legacy_map = {
            row["stage"]: _to_decimal(row["count"])
            for row in legacy_funnel["stages"]
        }
        new_map = {
            row["stage"]: _to_decimal(row["count"])
            for row in new_funnel["stages"]
        }
        for stage in [
            "Registered",
            "First Deposit",
            "Active",
            "Withdrawal",
            "Repeat Deposit",
        ]:
            rows.append(
                ParityRow(
                    endpoint="funnel",
                    metric=stage,
                    legacy_value=legacy_map.get(stage, Decimal("0")),
                    new_value=new_map.get(stage, Decimal("0")),
                )
            )
    return rows


def print_report(rows: list[ParityRow], tolerance_pct: Decimal) -> int:
    print("endpoint,metric,legacy,new,delta,delta_pct,status")
    failures = 0
    for row in rows:
        status = "OK" if abs(row.delta_pct) <= tolerance_pct else "DRIFT"
        if status == "DRIFT":
            failures += 1
        print(
            f"{row.endpoint},{row.metric},{row.legacy_value},{row.new_value},"
            f"{row.delta},{row.delta_pct:.4f},{status}"
        )
    return failures


def parse_args() -> argparse.Namespace:
    now = datetime.now(timezone.utc).date()
    default_to = now.isoformat()
    default_from = (now - timedelta(days=29)).isoformat()
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--legacy-base-url", required=True)
    parser.add_argument("--new-base-url", required=True)
    parser.add_argument("--legacy-api-key", default=None)
    parser.add_argument("--new-api-key", default=None)
    parser.add_argument("--date-from", default=default_from)
    parser.add_argument("--date-to", default=default_to)
    parser.add_argument("--tolerance-pct", type=Decimal, default=Decimal("5"))
    return parser.parse_args()


async def _main_async(args: argparse.Namespace) -> int:
    rows = await run_parity(
        legacy_base_url=args.legacy_base_url,
        new_base_url=args.new_base_url,
        legacy_api_key=args.legacy_api_key,
        new_api_key=args.new_api_key,
        date_from=args.date_from,
        date_to=args.date_to,
    )
    return print_report(rows, args.tolerance_pct)


def main() -> int:
    args = parse_args()
    failures = asyncio.run(_main_async(args))
    return 1 if failures else 0


if __name__ == "__main__":
    raise SystemExit(main())
