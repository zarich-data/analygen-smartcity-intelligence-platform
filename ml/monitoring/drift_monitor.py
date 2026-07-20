"""
ML Model Drift Monitor
=======================
Computes feature drift (PSI) and prediction drift daily.
Alerts if PSI > 0.2 (significant drift) or > 0.1 (moderate drift).
Writes results to postgres quality.model_drift_log.

Usage:
    python ml/monitoring/drift_monitor.py --model churn
    python ml/monitoring/drift_monitor.py --model fraud
    python ml/monitoring/drift_monitor.py --model all
"""
from __future__ import annotations

import argparse
import logging
import os
from datetime import date, datetime, timedelta
from pathlib import Path

import numpy as np
import pandas as pd
import psycopg2
from psycopg2.extras import execute_values

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger(__name__)

PG_CONN = os.getenv("POSTGRES_CONN", "postgresql://analygen:analygen@localhost:5432/analygen")
FEATURE_DIR = Path(os.getenv("ML_FEATURE_DIR", "ml/features/artifacts"))

PSI_THRESHOLDS = {"moderate": 0.1, "significant": 0.2}


def _psi(expected: np.ndarray, actual: np.ndarray, n_bins: int = 10) -> float:
    """Population Stability Index: 0 = no drift, >0.2 = significant drift."""
    bins = np.percentile(expected, np.linspace(0, 100, n_bins + 1))
    bins = np.unique(bins)
    if len(bins) < 2:
        return 0.0

    exp_counts, _ = np.histogram(expected, bins=bins)
    act_counts, _ = np.histogram(actual,   bins=bins)

    exp_pct = exp_counts / max(exp_counts.sum(), 1)
    act_pct = act_counts / max(act_counts.sum(), 1)

    # Avoid div-by-zero / log(0)
    exp_pct = np.where(exp_pct == 0, 1e-4, exp_pct)
    act_pct = np.where(act_pct == 0, 1e-4, act_pct)

    psi = np.sum((act_pct - exp_pct) * np.log(act_pct / exp_pct))
    return float(psi)


def _load_reference(model: str) -> pd.DataFrame:
    path = FEATURE_DIR / f"{model}_features.parquet"
    if not path.exists():
        raise FileNotFoundError(f"Reference features not found: {path}. Run feature_engineering.py first.")
    return pd.read_parquet(path)


def _load_recent_postgres(model: str, days: int = 1) -> pd.DataFrame:
    """Load yesterday's features from Postgres for comparison."""
    conn = psycopg2.connect(PG_CONN)
    table = "gold.mart_customer_churn" if model == "churn" else "gold.mart_fraud_signals"
    cutoff = (datetime.utcnow() - timedelta(days=days)).date()
    df = pd.read_sql(f"SELECT * FROM {table} WHERE computed_at::date >= '{cutoff}'", conn)
    conn.close()
    return df


def _write_drift_log(records: list[dict]):
    conn = psycopg2.connect(PG_CONN)
    cur = conn.cursor()
    cur.execute("""
        CREATE TABLE IF NOT EXISTS quality.model_drift_log (
            id SERIAL PRIMARY KEY,
            model_name TEXT NOT NULL,
            feature_name TEXT NOT NULL,
            psi_score NUMERIC(8,4),
            drift_level TEXT,
            run_date DATE DEFAULT CURRENT_DATE,
            created_at TIMESTAMP DEFAULT NOW()
        )
    """)
    execute_values(cur, """
        INSERT INTO quality.model_drift_log
            (model_name, feature_name, psi_score, drift_level, run_date)
        VALUES %s
    """, [(r["model"], r["feature"], r["psi"], r["level"], r["date"]) for r in records])
    conn.commit()
    cur.close()
    conn.close()


def monitor(model: str):
    log.info(f"Running drift monitor for model={model}")

    feature_cols = {
        "churn": [
            "days_since_last_order", "lifetime_orders", "orders_90d",
            "lifetime_gmv_ghs", "avg_order_value_ghs", "category_diversity",
        ],
        "fraud": [
            "tx_count_day", "total_amount_day_ghs", "avg_amount_ghs",
            "failed_tx_count", "micro_tx_count",
        ],
    }[model]

    ref_df = _load_reference(model)

    try:
        curr_df = _load_recent_postgres(model)
    except Exception as e:
        log.error(f"Could not load recent data: {e}")
        return

    records = []
    today = date.today()

    for feat in feature_cols:
        if feat not in ref_df.columns or feat not in curr_df.columns:
            log.warning(f"Feature {feat} missing in one of the datasets — skipping")
            continue

        psi = _psi(ref_df[feat].dropna().values, curr_df[feat].dropna().values)
        level = (
            "significant" if psi >= PSI_THRESHOLDS["significant"] else
            "moderate"    if psi >= PSI_THRESHOLDS["moderate"]    else
            "stable"
        )
        records.append({"model": model, "feature": feat, "psi": round(psi, 4), "level": level, "date": today})
        log.info(f"  {feat}: PSI={psi:.4f} → {level}")

        if level == "significant":
            log.warning(f"⚠️  SIGNIFICANT DRIFT on {model}.{feat} (PSI={psi:.4f}) — consider retraining")

    if records:
        _write_drift_log(records)
        log.info(f"Drift log written: {len(records)} features for model={model}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--model", choices=["churn", "fraud", "all"], default="all")
    args = parser.parse_args()
    if args.model == "all":
        for m in ("churn", "fraud"):
            monitor(m)
    else:
        monitor(args.model)
