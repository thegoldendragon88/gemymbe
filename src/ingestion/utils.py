"""Stable IDs when upstream omits player_id (withdrawals, etc.)."""

import hashlib


def stable_bigint_from_account(account: str) -> int:
    """Deterministic positive bigint from account name for player_id fields."""
    h = hashlib.sha256(account.encode("utf-8")).digest()[:8]
    n = int.from_bytes(h, "big", signed=False)
    # Keep in signed 64-bit range for PostgreSQL bigint compatibility
    return n % (2**63 - 1) or 1
