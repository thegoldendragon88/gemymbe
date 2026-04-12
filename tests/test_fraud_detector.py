"""Unit tests for FraudDetector (DuckDB paired-bet detection)."""

from datetime import datetime
from decimal import Decimal

import pytest

from src.fraud.detector import FraudDetector
from src.fraud.utils import generate_detection_id


class _FakeSettings:
    duckdb_threads = 1
    duckdb_memory_limit = "256MB"


@pytest.fixture
def detector():
    return FraudDetector(_FakeSettings())


def _make_record(
    player: str,
    bet_time: str = "2026-04-01T12:00:00",
    game_name: str = "Lightning Roulette",
    game_category: str = "live_casino",
    game_provider: str = "Evolution",
    stake: float = 100.0,
    bet_id: str = "BET001",
    match_id: str | None = "ROUND001",
    result: str = "win",
    payout: float = 200.0,
) -> dict:
    return {
        "player_account": player,
        "bet_time": bet_time,
        "game_provider": game_provider,
        "game_category": game_category,
        "game_name": game_name,
        "stake_amount": stake,
        "bet_id": bet_id,
        "match_id": match_id,
        "game_result": result,
        "payout_amount": payout,
    }


class TestFraudDetectorPairedBets:
    """Core detection rule: paired opposite bets."""

    def test_detects_basic_pair(self, detector: FraudDetector):
        records = [
            _make_record("alice", result="win", payout=200.0),
            _make_record("bob", result="lost", payout=0.0),
        ]
        detected = detector.find_paired_bets(records)
        assert len(detected) == 1
        pair = detected[0]
        assert pair["player_1"] == "alice"
        assert pair["player_2"] == "bob"
        assert pair["stake_amount"] == Decimal("100")
        assert pair["detection_rule"] == "paired_opposite_bets"

    def test_no_detection_same_result(self, detector: FraudDetector):
        records = [
            _make_record("alice", result="win"),
            _make_record("bob", result="win"),
        ]
        assert detector.find_paired_bets(records) == []

    def test_no_detection_different_stake(self, detector: FraudDetector):
        records = [
            _make_record("alice", result="win", stake=100),
            _make_record("bob", result="lost", stake=200),
        ]
        assert detector.find_paired_bets(records) == []

    def test_no_detection_different_game(self, detector: FraudDetector):
        records = [
            _make_record("alice", result="win", game_name="Game A"),
            _make_record("bob", result="lost", game_name="Game B"),
        ]
        assert detector.find_paired_bets(records) == []

    def test_no_detection_different_bet_time(self, detector: FraudDetector):
        records = [
            _make_record("alice", result="win", bet_time="2026-04-01T12:00:00"),
            _make_record("bob", result="lost", bet_time="2026-04-01T12:01:00"),
        ]
        assert detector.find_paired_bets(records) == []

    def test_pairs_same_second_different_subsecond(self, detector: FraudDetector):
        """Triton often gives distinct subsecond timestamps for the same round."""
        records = [
            _make_record(
                "alice",
                result="win",
                bet_time="2026-04-01T12:00:00.100000",
            ),
            _make_record(
                "bob",
                result="lost",
                bet_time="2026-04-01T12:00:00.900000",
            ),
        ]
        detected = detector.find_paired_bets(records)
        assert len(detected) == 1

    def test_egame_excluded(self, detector: FraudDetector):
        records = [
            _make_record("alice", result="win", game_category="egame"),
            _make_record("bob", result="lost", game_category="egame"),
        ]
        assert detector.find_paired_bets(records) == []

    def test_same_player_not_paired(self, detector: FraudDetector):
        records = [
            _make_record("alice", result="win"),
            _make_record("alice", result="lost"),
        ]
        assert detector.find_paired_bets(records) == []

    def test_no_duplicate_pairs(self, detector: FraudDetector):
        """Canonical ordering (player_1 < player_2) prevents A-B and B-A duplicates."""
        records = [
            _make_record("bob", result="win"),
            _make_record("alice", result="lost"),
        ]
        detected = detector.find_paired_bets(records)
        assert len(detected) == 1
        assert detected[0]["player_1"] == "alice"
        assert detected[0]["player_2"] == "bob"

    def test_match_id_join(self, detector: FraudDetector):
        """Pairs join on match_id when bet_id differs."""
        records = [
            _make_record("alice", result="win", bet_id="B1", match_id="ROUND1"),
            _make_record("bob", result="lost", bet_id="B2", match_id="ROUND1"),
        ]
        detected = detector.find_paired_bets(records)
        assert len(detected) == 1

    def test_empty_records(self, detector: FraudDetector):
        assert detector.find_paired_bets([]) == []

    def test_tie_result_not_paired(self, detector: FraudDetector):
        records = [
            _make_record("alice", result="tie"),
            _make_record("bob", result="lost"),
        ]
        assert detector.find_paired_bets(records) == []


class TestDetectionId:
    """generate_detection_id produces stable, canonical hashes."""

    def test_deterministic(self):
        dt = datetime(2026, 4, 1, 12, 0, 0)
        id1 = generate_detection_id("alice", "bob", dt, "BET1", "R1")
        id2 = generate_detection_id("alice", "bob", dt, "BET1", "R1")
        assert id1 == id2

    def test_canonical_player_ordering(self):
        dt = datetime(2026, 4, 1, 12, 0, 0)
        id_ab = generate_detection_id("alice", "bob", dt, "BET1", None)
        id_ba = generate_detection_id("bob", "alice", dt, "BET1", None)
        assert id_ab == id_ba

    def test_different_bets_different_ids(self):
        dt = datetime(2026, 4, 1, 12, 0, 0)
        id1 = generate_detection_id("alice", "bob", dt, "BET1", None)
        id2 = generate_detection_id("alice", "bob", dt, "BET2", None)
        assert id1 != id2
