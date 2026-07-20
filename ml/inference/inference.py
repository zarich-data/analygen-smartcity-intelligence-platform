"""
ML Inference Module
===================
Loads trained models from disk and exposes synchronous scoring functions
called by the FastAPI endpoints /ml/churn/score and /ml/fraud/score.

Design: models are loaded once at process start (module-level singletons)
to avoid I/O on every request. Hot-reload via SIGUSR1.
"""
from __future__ import annotations

import logging
import os
import signal
import threading
from dataclasses import dataclass, field
from datetime import datetime
from pathlib import Path
from typing import Dict, List, Optional

import joblib
import numpy as np

log = logging.getLogger(__name__)

MODEL_DIR = Path(os.getenv("ML_MODEL_DIR", "ml/models"))
FEATURE_DIR = Path(os.getenv("ML_FEATURE_DIR", "ml/features/artifacts"))

_lock = threading.Lock()


@dataclass
class ChurnScore:
    customer_id: str
    churn_probability: float
    churn_risk_tier: str
    recommended_intervention: str
    model_version: str
    scored_at: datetime


@dataclass
class FraudScore:
    entity_id: str
    entity_type: str
    fraud_probability: float
    risk_tier: str
    fraud_signals: List[str]
    recommended_action: str
    model_version: str
    scored_at: datetime


# ── Model registry ─────────────────────────────────────────────────────────────

class _ModelRegistry:
    """Thread-safe lazy model loader."""

    def __init__(self):
        self._churn_model = None
        self._churn_scaler = None
        self._fraud_model = None
        self._fraud_scaler = None
        self._churn_version = "churn_v2.0.0"
        self._fraud_version = "fraud_v1.0.0"

    def _load_churn(self):
        churn_path = MODEL_DIR / "churn_v2.pkl"
        scaler_path = FEATURE_DIR / "churn_scaler.pkl"
        if churn_path.exists():
            self._churn_model = joblib.load(churn_path)
            log.info(f"Loaded churn model from {churn_path}")
        else:
            log.warning(f"Churn model not found at {churn_path} — using heuristic fallback")
        if scaler_path.exists():
            self._churn_scaler = joblib.load(scaler_path)

    def _load_fraud(self):
        fraud_path = MODEL_DIR / "fraud_v1.pkl"
        scaler_path = FEATURE_DIR / "fraud_scaler.pkl"
        if fraud_path.exists():
            self._fraud_model = joblib.load(fraud_path)
            log.info(f"Loaded fraud model from {fraud_path}")
        else:
            log.warning(f"Fraud model not found at {fraud_path} — using rule-based fallback")
        if scaler_path.exists():
            self._fraud_scaler = joblib.load(scaler_path)

    def load_all(self):
        with _lock:
            self._load_churn()
            self._load_fraud()

    @property
    def churn_model(self):
        if self._churn_model is None:
            with _lock:
                if self._churn_model is None:
                    self._load_churn()
        return self._churn_model

    @property
    def churn_scaler(self):
        return self._churn_scaler

    @property
    def fraud_model(self):
        if self._fraud_model is None:
            with _lock:
                if self._fraud_model is None:
                    self._load_fraud()
        return self._fraud_model

    @property
    def fraud_scaler(self):
        return self._fraud_scaler


_registry = _ModelRegistry()


def reload_models(signum=None, frame=None):
    """Hot-reload models on SIGUSR1."""
    log.info("Reloading ML models (SIGUSR1 received) …")
    _registry.load_all()


signal.signal(signal.SIGUSR1, reload_models)


# ── Churn scoring ──────────────────────────────────────────────────────────────

CHURN_FEATURES_ORDER = [
    "days_since_last_order", "customer_age_days", "lifetime_orders",
    "orders_90d", "orders_30d", "orders_per_30d_rate", "lifetime_gmv_ghs",
    "gmv_90d_ghs", "avg_order_value_ghs", "category_diversity", "city_diversity",
    "had_cancellation", "lifetime_payments", "payment_providers_used",
    "failed_payment_count", "lifetime_app_sessions", "avg_session_duration_s",
    "active_days_app",
]

INTERVENTIONS = {
    "critical": "Immediate personal outreach + 30% discount voucher",
    "high": "Automated re-engagement email + free delivery week",
    "medium": "Loyalty points bonus on next 3 orders",
    "low": "Standard newsletter — monitor monthly",
}


def score_churn(
    customer_id: str,
    days_since_last_order: int,
    lifetime_orders: int,
    orders_90d: int,
    orders_30d: int,
    lifetime_gmv_ghs: float,
    avg_order_value_ghs: float,
    category_diversity: int,
    had_cancellation: bool = False,
    lifetime_payments: int = 0,
    payment_providers_used: int = 1,
    failed_payment_count: int = 0,
    lifetime_app_sessions: int = 0,
    avg_session_duration_s: float = 0.0,
    active_days_app: int = 0,
    customer_age_days: int = 30,
    orders_per_30d_rate: float = 0.0,
    gmv_90d_ghs: float = 0.0,
    city_diversity: int = 1,
) -> ChurnScore:
    feature_vec = np.array([[
        days_since_last_order, customer_age_days, lifetime_orders,
        orders_90d, orders_30d, orders_per_30d_rate, lifetime_gmv_ghs,
        gmv_90d_ghs, avg_order_value_ghs, category_diversity, city_diversity,
        int(had_cancellation), lifetime_payments, payment_providers_used,
        failed_payment_count, lifetime_app_sessions, avg_session_duration_s,
        active_days_app,
    ]])

    model = _registry.churn_model
    if model is not None:
        scaler = _registry.churn_scaler
        if scaler is not None:
            feature_vec[:, :17] = scaler.transform(feature_vec[:, :17])
        prob = float(model.predict_proba(feature_vec)[0, 1])
        version = "churn_v2.1.0-xgb"
    else:
        # Heuristic fallback
        prob = _heuristic_churn(days_since_last_order, orders_90d, avg_order_value_ghs, category_diversity)
        version = "churn_v0-heuristic"

    tier = "critical" if prob > 0.75 else "high" if prob > 0.60 else "medium" if prob > 0.35 else "low"

    return ChurnScore(
        customer_id=customer_id,
        churn_probability=round(prob, 4),
        churn_risk_tier=tier,
        recommended_intervention=INTERVENTIONS[tier],
        model_version=version,
        scored_at=datetime.utcnow(),
    )


def _heuristic_churn(days_since: int, orders_90d: int, aov: float, cat_div: int) -> float:
    score = 0.0
    if days_since > 60: score += 0.50
    elif days_since > 30: score += 0.35
    elif days_since > 14: score += 0.15
    if orders_90d == 0: score += 0.30
    elif orders_90d < 2: score += 0.15
    elif orders_90d > 10: score -= 0.10
    if aov < 20: score += 0.10
    if cat_div <= 1: score += 0.05
    return max(0.0, min(1.0, score))


# ── Fraud scoring ──────────────────────────────────────────────────────────────

FRAUD_ACTIONS = {"block": "block", "high": "review", "medium": "review", "low": "allow"}


def score_fraud(
    entity_id: str,
    entity_type: str,
    tx_count_day: int,
    total_amount_day_ghs: float,
    avg_amount_ghs: float,
    max_single_tx_ghs: float,
    min_single_tx_ghs: float,
    providers_used: int,
    failed_tx_count: int,
    micro_tx_count: int,
    high_value_tx_count: int,
) -> FraudScore:
    signals: List[str] = []

    feature_vec = np.array([[
        tx_count_day, total_amount_day_ghs, avg_amount_ghs,
        max_single_tx_ghs, min_single_tx_ghs, providers_used,
        failed_tx_count, micro_tx_count, high_value_tx_count,
    ]])

    model = _registry.fraud_model
    if model is not None:
        scaler = _registry.fraud_scaler
        if scaler is not None:
            feature_vec = scaler.transform(feature_vec)
        prob = float(model.predict_proba(feature_vec)[0, 1])
        version = "fraud_v1.3.0-xgb"
    else:
        prob, signals = _rule_based_fraud(
            tx_count_day, total_amount_day_ghs, micro_tx_count,
            failed_tx_count, high_value_tx_count, providers_used,
        )
        version = "fraud_v0-rules"

    tier = "block" if prob > 0.80 else "high" if prob > 0.60 else "medium" if prob > 0.30 else "low"

    # Always surface rule signals even with ML model
    if tx_count_day > 20: signals.append(f"high_velocity: {tx_count_day} tx today")
    if micro_tx_count > 2: signals.append(f"micro_tx_pattern: {micro_tx_count} micro-transactions")
    if failed_tx_count > 3: signals.append(f"failed_payments: {failed_tx_count} failures")

    return FraudScore(
        entity_id=entity_id,
        entity_type=entity_type,
        fraud_probability=round(prob, 4),
        risk_tier=tier,
        fraud_signals=signals,
        recommended_action=FRAUD_ACTIONS[tier],
        model_version=version,
        scored_at=datetime.utcnow(),
    )


def _rule_based_fraud(tx_count, total_amount, micro_tx, failed_tx, high_value, providers):
    signals = []
    score = 0.0
    if tx_count > 20:      score += 0.30; signals.append(f"high_velocity: {tx_count}")
    if total_amount > 5000: score += 0.20; signals.append(f"high_daily_spend: {total_amount} GHS")
    if micro_tx > 2:       score += 0.20; signals.append("micro_tx_card_testing")
    if failed_tx > 3:      score += 0.15; signals.append(f"failed_payments: {failed_tx}")
    if high_value > 2:     score += 0.10; signals.append(f"multiple_high_value: {high_value}")
    if providers > 3:      score += 0.10; signals.append(f"many_providers: {providers}")
    return min(score, 1.0), signals
