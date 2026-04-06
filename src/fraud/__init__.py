"""Fraud detection module — DuckDB paired-bet detection."""

from src.fraud.detector import FraudDetector
from src.fraud.service import FraudDetectionService, get_fraud_service

__all__ = [
    "FraudDetector",
    "FraudDetectionService",
    "get_fraud_service",
]
