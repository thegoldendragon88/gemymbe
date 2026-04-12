"""
Map Triton crawler values → golden-empire-be semantics (fraud / analytics parity).

See plan: game_result win/lost, game_category vs egame slot filter, order_stats.
"""

from decimal import Decimal, InvalidOperation


def normalize_game_result(raw: str | None) -> str:
    if not raw:
        return "lost"
    s = str(raw).strip().lower()
    if s in ("win", "won", "w"):
        return "win"
    if s in ("lost", "lose", "loss", "l", "false"):
        return "lost"
    if s in ("tie", "draw", "push"):
        return "tie"
    # Some feeds use numeric or English loss variants
    if s in ("loss", "defeat"):
        return "lost"
    return s


def normalize_game_category(raw: str | None) -> str:
    """
    Fraud stack excludes game_category == 'egame' (slots). Triton uses 'Slot'.
    Store 'egame' for slot-like categories so BE fraud filters apply unchanged.
    """
    if not raw:
        return "unknown"
    s = str(raw).strip()
    low = s.lower()
    if low in ("slot", "slots", "egame", "e-game"):
        return "egame"
    return s


def normalize_order_status(raw: str | None) -> str:
    """Map Triton statuses toward BE vocabulary (success, pending, failed, ...)."""
    if not raw:
        return "unknown"
    s = str(raw).strip().lower()
    if s in ("approved", "success", "completed", "complete"):
        return "success"
    if s in ("pending", "processing"):
        return "pending"
    if s in ("failed", "fail", "rejected"):
        return "failed"
    if s in ("cancelled", "canceled"):
        return "cancelled"
    if s in ("payout",):
        return "payout"
    return s


def to_decimal(val: object | None, default: str = "0") -> Decimal:
    if val is None:
        return Decimal(default)
    try:
        return Decimal(str(val))
    except (InvalidOperation, ValueError, TypeError):
        return Decimal(default)
