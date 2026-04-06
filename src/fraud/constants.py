"""Constants and enums for fraud detection levels and risk classification."""

from enum import IntEnum, StrEnum


class DetectionLevel(IntEnum):
    LEVEL_1 = 1
    LEVEL_2 = 2
    LEVEL_3 = 3
    LEVEL_4 = 4
    LEVEL_5 = 5


class RiskLevel(StrEnum):
    LOW = "low"
    MEDIUM = "medium"
    HIGH = "high"


BET_AMOUNT_THRESHOLD = 2_000

NET_WIN_LOW_THRESHOLD = 10_000
PENDING_WITHDRAWAL_MEDIUM_THRESHOLD = 20_000
PENDING_WITHDRAWAL_HIGH_THRESHOLD = 50_000
SUCCESS_WITHDRAWAL_THRESHOLD = 5_000

LEVEL_LABELS: dict[int, str] = {
    1: "level_1",
    2: "level_2",
    3: "level_3",
    4: "level_4",
    5: "level_5",
}

BLACKLISTED_LABEL = "blacklisted"
