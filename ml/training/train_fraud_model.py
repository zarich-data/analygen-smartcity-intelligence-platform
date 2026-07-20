"""
Fraud Model Training
=====================
Trains an XGBoost fraud classifier on features from mart_fraud_signals.
Logs to MLflow. Saves to ml/models/fraud_v1.pkl.

Usage:
    python ml/training/train_fraud_model.py
"""
from __future__ import annotations

import argparse
import logging
import os
import sys
from datetime import datetime
from pathlib import Path

import joblib
import mlflow
import mlflow.sklearn
import pandas as pd
from sklearn.metrics import classification_report, roc_auc_score, average_precision_score
from sklearn.model_selection import train_test_split
from xgboost import XGBClassifier

sys.path.insert(0, str(Path(__file__).parent.parent.parent))
from ml.features.feature_engineering import build_fraud_features, FRAUD_FEATURE_COLS

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger(__name__)

MODEL_DIR = Path("ml/models")
MODEL_DIR.mkdir(parents=True, exist_ok=True)

MLFLOW_TRACKING_URI = os.getenv("MLFLOW_TRACKING_URI", "http://localhost:5000")
EXPERIMENT_NAME = "analygen-fraud-detection"


def train(n_estimators: int = 300, max_depth: int = 6, learning_rate: float = 0.03):
    mlflow.set_tracking_uri(MLFLOW_TRACKING_URI)
    mlflow.set_experiment(EXPERIMENT_NAME)

    log.info("Loading fraud features …")
    X, y = build_fraud_features()

    # Fraud is highly imbalanced — expect < 2% positive
    fraud_rate = y.mean()
    log.info(f"Fraud rate: {fraud_rate*100:.2f}%")

    X_train, X_test, y_train, y_test = train_test_split(
        X, y, test_size=0.20, stratify=y, random_state=42
    )

    scale_pos_weight = (y_train == 0).sum() / max((y_train == 1).sum(), 1)

    model = XGBClassifier(
        n_estimators=n_estimators,
        max_depth=max_depth,
        learning_rate=learning_rate,
        scale_pos_weight=scale_pos_weight,
        subsample=0.8,
        colsample_bytree=0.8,
        min_child_weight=5,     # regularise against overfitting on rare fraud
        gamma=1.0,
        use_label_encoder=False,
        eval_metric="aucpr",    # area under PR curve — better for imbalanced
        random_state=42,
        n_jobs=-1,
    )

    with mlflow.start_run(run_name=f"fraud_xgb_{datetime.utcnow().strftime('%Y%m%d_%H%M')}") as run:
        mlflow.log_params({
            "n_estimators": n_estimators,
            "max_depth": max_depth,
            "learning_rate": learning_rate,
            "scale_pos_weight": round(scale_pos_weight, 3),
            "fraud_rate_pct": round(fraud_rate * 100, 4),
        })

        model.fit(X_train, y_train, eval_set=[(X_test, y_test)], verbose=False)

        y_pred = model.predict(X_test)
        y_proba = model.predict_proba(X_test)[:, 1]

        auc = roc_auc_score(y_test, y_proba)
        ap = average_precision_score(y_test, y_proba)

        mlflow.log_metrics({
            "test_auc_roc": auc,
            "test_avg_precision": ap,
            "test_precision_fraud": classification_report(y_test, y_pred, output_dict=True).get("1", {}).get("precision", 0),
            "test_recall_fraud": classification_report(y_test, y_pred, output_dict=True).get("1", {}).get("recall", 0),
        })

        log.info(f"Test AUC-ROC: {auc:.4f}  Avg Precision: {ap:.4f}")
        log.info(f"\n{classification_report(y_test, y_pred)}")

        model_path = MODEL_DIR / "fraud_v1.pkl"
        joblib.dump(model, model_path)
        mlflow.sklearn.log_model(model, "fraud_model")
        mlflow.log_artifact(str(model_path))
        log.info(f"Model saved → {model_path}  run={run.info.run_id}")

    return model, auc


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--n-estimators", type=int, default=300)
    parser.add_argument("--max-depth", type=int, default=6)
    parser.add_argument("--learning-rate", type=float, default=0.03)
    args = parser.parse_args()
    train(args.n_estimators, args.max_depth, args.learning_rate)
