"""
Churn Model Training
=====================
Trains an XGBoost churn classifier on features from mart_customer_churn.
Logs to MLflow. Saves model artifact to ml/models/churn_v{version}.pkl.

Usage:
    python ml/training/train_churn_model.py
    python ml/training/train_churn_model.py --n-estimators 300 --max-depth 6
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
import numpy as np
import pandas as pd
from sklearn.metrics import (
    classification_report,
    roc_auc_score,
    average_precision_score,
    confusion_matrix,
)
from sklearn.model_selection import StratifiedKFold, cross_val_score, train_test_split
from xgboost import XGBClassifier

sys.path.insert(0, str(Path(__file__).parent.parent.parent))
from ml.features.feature_engineering import build_churn_features, CHURN_FEATURE_COLS

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger(__name__)

MODEL_DIR = Path("ml/models")
MODEL_DIR.mkdir(parents=True, exist_ok=True)

MLFLOW_TRACKING_URI = os.getenv("MLFLOW_TRACKING_URI", "http://localhost:5000")
EXPERIMENT_NAME = "analygen-churn-prediction"


def train(n_estimators: int = 200, max_depth: int = 5, learning_rate: float = 0.05):
    mlflow.set_tracking_uri(MLFLOW_TRACKING_URI)
    mlflow.set_experiment(EXPERIMENT_NAME)

    log.info("Loading churn features …")
    X, y = build_churn_features()

    X_train, X_test, y_train, y_test = train_test_split(
        X, y, test_size=0.20, stratify=y, random_state=42
    )

    log.info(f"Train: {len(X_train):,}  Test: {len(X_test):,}  Churn rate: {y.mean()*100:.1f}%")

    # Class weight: churn is minority class
    scale_pos_weight = (y_train == 0).sum() / max((y_train == 1).sum(), 1)

    model = XGBClassifier(
        n_estimators=n_estimators,
        max_depth=max_depth,
        learning_rate=learning_rate,
        scale_pos_weight=scale_pos_weight,
        subsample=0.8,
        colsample_bytree=0.8,
        use_label_encoder=False,
        eval_metric="logloss",
        random_state=42,
        n_jobs=-1,
    )

    with mlflow.start_run(run_name=f"churn_xgb_{datetime.utcnow().strftime('%Y%m%d_%H%M')}") as run:
        mlflow.log_params({
            "n_estimators": n_estimators,
            "max_depth": max_depth,
            "learning_rate": learning_rate,
            "scale_pos_weight": round(scale_pos_weight, 3),
            "train_size": len(X_train),
            "test_size": len(X_test),
            "churn_rate_pct": round(y.mean() * 100, 2),
            "features": CHURN_FEATURE_COLS,
        })

        # Cross-validation
        cv_scores = cross_val_score(
            model, X_train, y_train,
            cv=StratifiedKFold(n_splits=5, shuffle=True, random_state=42),
            scoring="roc_auc",
            n_jobs=-1,
        )
        log.info(f"CV AUC: {cv_scores.mean():.4f} ± {cv_scores.std():.4f}")
        mlflow.log_metric("cv_auc_mean", cv_scores.mean())
        mlflow.log_metric("cv_auc_std", cv_scores.std())

        # Final fit
        model.fit(
            X_train, y_train,
            eval_set=[(X_test, y_test)],
            verbose=False,
        )

        # Evaluation
        y_pred = model.predict(X_test)
        y_proba = model.predict_proba(X_test)[:, 1]

        auc = roc_auc_score(y_test, y_proba)
        ap = average_precision_score(y_test, y_proba)
        report = classification_report(y_test, y_pred, output_dict=True)

        mlflow.log_metrics({
            "test_auc_roc": auc,
            "test_avg_precision": ap,
            "test_precision_churn": report.get("1", {}).get("precision", 0),
            "test_recall_churn": report.get("1", {}).get("recall", 0),
            "test_f1_churn": report.get("1", {}).get("f1-score", 0),
        })

        log.info(f"Test AUC-ROC: {auc:.4f}  AP: {ap:.4f}")
        log.info(f"\n{classification_report(y_test, y_pred)}")

        # Feature importance
        feat_imp = pd.Series(model.feature_importances_, index=CHURN_FEATURE_COLS)
        top_features = feat_imp.nlargest(10).to_dict()
        log.info(f"Top features: {top_features}")

        # Save model
        model_path = MODEL_DIR / "churn_v2.pkl"
        joblib.dump(model, model_path)
        mlflow.sklearn.log_model(model, "churn_model")
        mlflow.log_artifact(str(model_path))

        log.info(f"Model saved → {model_path}")
        log.info(f"MLflow run: {run.info.run_id}")

    return model, auc


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--n-estimators", type=int, default=200)
    parser.add_argument("--max-depth", type=int, default=5)
    parser.add_argument("--learning-rate", type=float, default=0.05)
    args = parser.parse_args()
    train(args.n_estimators, args.max_depth, args.learning_rate)
