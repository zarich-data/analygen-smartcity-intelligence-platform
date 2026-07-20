"""
ML Feature Engineering Pipeline
=================================
Reads from the Gold layer (mart_customer_churn, mart_fraud_signals)
and produces feature matrices for model training and inference.

Usage:
    python ml/features/feature_engineering.py --mode churn
    python ml/features/feature_engineering.py --mode fraud
    python ml/features/feature_engineering.py --mode all
"""
from __future__ import annotations

import argparse
import logging
import os
from pathlib import Path
from typing import Tuple

import numpy as np
import pandas as pd
import duckdb
from sklearn.preprocessing import StandardScaler, LabelEncoder
import joblib

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger(__name__)

MINIO_ENDPOINT = os.getenv("MINIO_ENDPOINT", "http://localhost:9000")
MINIO_KEY = os.getenv("MINIO_ACCESS_KEY", "analygen")
MINIO_SECRET = os.getenv("MINIO_SECRET_KEY", "analygen123")
PG_CONN = os.getenv("POSTGRES_CONN", "postgresql://analygen:analygen@localhost:5432/analygen")

FEATURE_OUTPUT_DIR = Path("ml/features/artifacts")
FEATURE_OUTPUT_DIR.mkdir(parents=True, exist_ok=True)


# ── DuckDB helpers ─────────────────────────────────────────────────────────────

def _get_duckdb() -> duckdb.DuckDBPyConnection:
    con = duckdb.connect()
    con.execute("INSTALL httpfs; LOAD httpfs;")
    con.execute(f"""
        SET s3_endpoint='{MINIO_ENDPOINT.replace("http://", "")}';
        SET s3_access_key_id='{MINIO_KEY}';
        SET s3_secret_access_key='{MINIO_SECRET}';
        SET s3_use_ssl=false;
        SET s3_url_style='path';
    """)
    return con


# ── Churn Features ─────────────────────────────────────────────────────────────

CHURN_FEATURE_COLS = [
    "days_since_last_order",
    "customer_age_days",
    "lifetime_orders",
    "orders_90d",
    "orders_30d",
    "orders_per_30d_rate",
    "lifetime_gmv_ghs",
    "gmv_90d_ghs",
    "avg_order_value_ghs",
    "category_diversity",
    "city_diversity",
    "had_cancellation",
    "lifetime_payments",
    "payment_providers_used",
    "failed_payment_count",
    "lifetime_app_sessions",
    "avg_session_duration_s",
    "active_days_app",
]

CHURN_TARGET_COL = "is_churned_label"


def build_churn_features() -> Tuple[pd.DataFrame, pd.Series]:
    """Load mart_customer_churn and return (X, y) ready for sklearn."""
    log.info("Building churn feature matrix …")
    con = _get_duckdb()

    # Try Gold parquet first; fall back to Postgres
    try:
        df = con.execute("""
            SELECT * FROM read_parquet('s3a://gold/mart_customer_churn/**/*.parquet')
        """).df()
        log.info(f"Loaded {len(df):,} churn rows from Gold (Parquet)")
    except Exception as e:
        log.warning(f"Gold Parquet unavailable ({e}), falling back to Postgres …")
        import psycopg2
        conn = psycopg2.connect(PG_CONN)
        df = pd.read_sql("SELECT * FROM gold.mart_customer_churn", conn)
        conn.close()
        log.info(f"Loaded {len(df):,} churn rows from Postgres gold schema")

    # Feature prep
    df = df.dropna(subset=["customer_id", CHURN_TARGET_COL])
    df[CHURN_FEATURE_COLS] = df[CHURN_FEATURE_COLS].fillna(0)

    X = df[CHURN_FEATURE_COLS].copy()
    y = df[CHURN_TARGET_COL].astype(int)

    # Scale continuous features
    scaler = StandardScaler()
    continuous = [c for c in CHURN_FEATURE_COLS if c not in ("had_cancellation",)]
    X[continuous] = scaler.fit_transform(X[continuous])

    # Persist scaler
    scaler_path = FEATURE_OUTPUT_DIR / "churn_scaler.pkl"
    joblib.dump(scaler, scaler_path)
    log.info(f"Churn scaler saved → {scaler_path}")

    # Save feature matrix
    feat_path = FEATURE_OUTPUT_DIR / "churn_features.parquet"
    df[["customer_id"] + CHURN_FEATURE_COLS + [CHURN_TARGET_COL]].to_parquet(feat_path, index=False)
    log.info(f"Churn features saved → {feat_path}  shape={X.shape}")

    return X, y


# ── Fraud Features ─────────────────────────────────────────────────────────────

FRAUD_FEATURE_COLS = [
    "tx_count_day",
    "total_amount_day_ghs",
    "avg_amount_ghs",
    "max_single_tx_ghs",
    "min_single_tx_ghs",
    "providers_used",
    "failed_tx_count",
    "micro_tx_count",
    "high_value_tx_count",
]

FRAUD_TARGET_COL = "fraud_signal_score"   # treat as regression; threshold at 50 for binary


def build_fraud_features() -> Tuple[pd.DataFrame, pd.Series]:
    """Load mart_fraud_signals and return (X, y_binary)."""
    log.info("Building fraud feature matrix …")
    con = _get_duckdb()

    try:
        df = con.execute("""
            SELECT * FROM read_parquet('s3a://gold/mart_fraud_signals/**/*.parquet')
            WHERE entity_type = 'customer'
        """).df()
        log.info(f"Loaded {len(df):,} fraud rows from Gold (Parquet)")
    except Exception as e:
        log.warning(f"Gold Parquet unavailable ({e}), falling back to Postgres …")
        import psycopg2
        conn = psycopg2.connect(PG_CONN)
        df = pd.read_sql(
            "SELECT * FROM gold.mart_fraud_signals WHERE entity_type = 'customer'", conn
        )
        conn.close()

    df = df.dropna(subset=["entity_id"])
    df[FRAUD_FEATURE_COLS] = df[FRAUD_FEATURE_COLS].fillna(0)

    X = df[FRAUD_FEATURE_COLS].copy()
    # Binary target: fraud_signal_score >= 50 → fraud
    y = (df[FRAUD_TARGET_COL] >= 50).astype(int)

    scaler = StandardScaler()
    X_scaled = pd.DataFrame(scaler.fit_transform(X), columns=FRAUD_FEATURE_COLS)

    scaler_path = FEATURE_OUTPUT_DIR / "fraud_scaler.pkl"
    joblib.dump(scaler, scaler_path)
    log.info(f"Fraud scaler saved → {scaler_path}")

    feat_path = FEATURE_OUTPUT_DIR / "fraud_features.parquet"
    df[["entity_id", "signal_date"] + FRAUD_FEATURE_COLS + [FRAUD_TARGET_COL]].to_parquet(feat_path, index=False)
    log.info(f"Fraud features saved → {feat_path}  shape={X.shape}")

    return X_scaled, y


# ── CLI ────────────────────────────────────────────────────────────────────────

if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Build ML feature matrices")
    parser.add_argument("--mode", choices=["churn", "fraud", "all"], default="all")
    args = parser.parse_args()

    if args.mode in ("churn", "all"):
        X_c, y_c = build_churn_features()
        log.info(f"Churn: {X_c.shape[0]:,} samples, {y_c.mean()*100:.1f}% churned")

    if args.mode in ("fraud", "all"):
        X_f, y_f = build_fraud_features()
        log.info(f"Fraud: {X_f.shape[0]:,} samples, {y_f.mean()*100:.1f}% fraud")
