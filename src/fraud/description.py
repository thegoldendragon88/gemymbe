"""Fraud description context builder for OpenAI generation."""

from datetime import datetime
from decimal import Decimal
from typing import Any, Union

from src.fraud.constants import BET_AMOUNT_THRESHOLD
from src.models.detected_bet_log import DetectedBetLog
from src.models.detected_player import DetectedPlayer
from src.schemas.detected_bet_log import Findings, FlaggedPlayerDetail, RuleConditions


def _get(det: Union[dict, DetectedBetLog], key: str, default: Any = None) -> Any:
    if hasattr(det, key):
        return getattr(det, key)
    if isinstance(det, dict):
        return det.get(key, default)
    return default


def build_description_context(
    detection: Union[dict, DetectedBetLog],
    dp1: DetectedPlayer | None,
    dp2: DetectedPlayer | None,
) -> dict[str, Any]:
    stake = _get(detection, "stake_amount")
    stake_amount = Decimal(str(stake)) if stake else Decimal("0")
    stake_above = stake_amount >= Decimal(BET_AMOUNT_THRESHOLD)
    stake_threshold_str = ">= 2000" if stake_above else "< 2000"

    bonus_used = (dp1 and dp1.has_bonus_orders) or (dp2 and dp2.has_bonus_orders)
    p1_pending = dp1 and dp1.pending_withdrawal_amount and dp1.pending_withdrawal_amount > 0
    p2_pending = dp2 and dp2.pending_withdrawal_amount and dp2.pending_withdrawal_amount > 0
    pending_withdrawal = p1_pending or p2_pending
    shared_ip = (dp1 and dp1.ip_shared_with_detected) or (dp2 and dp2.ip_shared_with_detected)

    fraud_level = dp1.detection_level if dp1 else (dp2.detection_level if dp2 else 1)

    rule_conditions = RuleConditions(
        identical_stake=True,
        same_game=True,
        same_table=bool(_get(detection, "match_id")),
        same_timestamp=True,
        shared_ip=bool(shared_ip),
        bonus_used=bool(bonus_used),
        pending_withdrawal=bool(pending_withdrawal),
        stake_threshold=stake_threshold_str,
    )

    bet_time = _get(detection, "bet_time")
    if isinstance(bet_time, datetime):
        bet_time_str = bet_time.isoformat() if bet_time.tzinfo else bet_time.strftime("%Y-%m-%dT%H:%M:%S")
    else:
        bet_time_str = str(bet_time) if bet_time else ""

    table_id = _get(detection, "match_id") or "N/A"
    game_name = _get(detection, "game_name") or ""

    findings = Findings(
        game=game_name, table=table_id, stake_amount=stake_amount,
        bet_time=bet_time_str, players_involved=2,
    )

    def _make_player(username: str, dp: DetectedPlayer | None) -> FlaggedPlayerDetail:
        pending = bool(dp and dp.pending_withdrawal_amount and dp.pending_withdrawal_amount > 0) if dp else False
        return FlaggedPlayerDetail(
            username=username, game=game_name, table=table_id, stake_amount=stake_amount,
            bet_time=bet_time_str, bonus_used=dp.has_bonus_orders if dp else False,
            pending_withdrawal=pending, ip_shared=dp.ip_shared_with_detected if dp else False,
        )

    players = [
        _make_player(_get(detection, "player_1", ""), dp1),
        _make_player(_get(detection, "player_2", ""), dp2),
    ]

    risk_percentage = fraud_level * 20
    confidence_base = 60
    if shared_ip:
        confidence_base += 20
    if bonus_used:
        confidence_base += 10
    if pending_withdrawal:
        confidence_base += 5
    confidence_percentage = min(95, confidence_base)

    fraud_type = "xbet_pattern"
    rule = _get(detection, "detection_rule")
    if rule:
        fraud_type = str(rule).replace(" ", "_")

    return {
        "fraud_level": fraud_level,
        "fraud_type": fraud_type,
        "risk_percentage": risk_percentage,
        "confidence_percentage": confidence_percentage,
        "rule_conditions": rule_conditions.model_dump(mode="json"),
        "findings": findings.model_dump(mode="json"),
        "players": [p.model_dump(mode="json") for p in players],
    }
