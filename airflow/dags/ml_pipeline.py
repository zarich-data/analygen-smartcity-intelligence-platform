"""
Analygen ML Pipeline DAG
=========================
Daily: drift check → conditional retrain → reload API models.

Schedule: 08:00 WAT (after Gold layer is fresh from dbt_transformation_pipeline).
Dependencies: waits for dbt_transformation_pipeline to complete.

Tasks:
    1. check_feature_data    — confirm Gold marts have fresh data
    2. run_feature_engineering — build/refresh feature matrices
    3. check_churn_drift     — compute PSI; set XCom flag if significant
    4. check_fraud_drift     — compute PSI; set XCom flag if significant
    5. retrain_churn_model   — conditional on drift or schedule (weekly forced)
    6. retrain_fraud_model   — conditional on drift or schedule (weekly forced)
    7. reload_api_models     — SIGUSR1 to API process (hot-reload without restart)
    8. notify_complete       — Slack/email summary
"""
from __future__ import annotations

from datetime import datetime, timedelta
import logging
import os
import subprocess

from airflow import DAG
from airflow.operators.python import PythonOperator, BranchPythonOperator
from airflow.operators.empty import EmptyOperator
from airflow.sensors.external_task import ExternalTaskSensor
from airflow.utils.dates import days_ago

logger = logging.getLogger(__name__)

PLATFORM_DIR = os.getenv("ANALYGEN_PLATFORM_DIR", "/opt/airflow")
ML_DIR       = os.path.join(PLATFORM_DIR, "ml")

default_args = {
    "owner": "ml-engineering-team",
    "depends_on_past": False,
    "email": ["data-alerts@analygen.gh"],
    "email_on_failure": True,
    "email_on_retry": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=10),
    "execution_timeout": timedelta(hours=2),
}


# ── Task functions ─────────────────────────────────────────────────────────────

def _check_feature_data(**ctx):
    """Confirm Gold marts were updated in last 24h."""
    import psycopg2
    from datetime import date, timedelta
    pg = os.getenv("POSTGRES_CONN", "postgresql://analygen:analygen@postgres:5432/analygen")
    conn = psycopg2.connect(pg)
    cur = conn.cursor()
    yesterday = (date.today() - timedelta(days=1)).isoformat()
    cur.execute(
        "SELECT COUNT(*) FROM gold.mart_customer_churn WHERE computed_at::date >= %s",
        (yesterday,),
    )
    count = cur.fetchone()[0]
    cur.close(); conn.close()
    if count == 0:
        raise ValueError(f"mart_customer_churn has no rows since {yesterday} — aborting ML pipeline")
    logger.info(f"Gold data check passed: {count:,} churn rows since {yesterday}")


def _run_feature_engineering(**ctx):
    result = subprocess.run(
        ["python", "-m", "ml.features.feature_engineering", "--mode", "all"],
        cwd=PLATFORM_DIR, capture_output=True, text=True,
    )
    if result.returncode != 0:
        raise RuntimeError(f"Feature engineering failed:\n{result.stderr}")
    logger.info(result.stdout)


def _check_drift(model: str, **ctx):
    """Run PSI drift check. Push significant_drift=True to XCom if PSI > 0.2."""
    result = subprocess.run(
        ["python", "-m", "ml.monitoring.drift_monitor", "--model", model],
        cwd=PLATFORM_DIR, capture_output=True, text=True,
    )
    if result.returncode != 0:
        raise RuntimeError(f"Drift monitor failed:\n{result.stderr}")
    significant = "SIGNIFICANT DRIFT" in result.stdout or "SIGNIFICANT DRIFT" in result.stderr
    ctx["ti"].xcom_push(key=f"{model}_significant_drift", value=significant)
    logger.info(f"{model} drift check: significant={significant}")


def _should_retrain(model: str, **ctx):
    """Branch: retrain if drift detected OR it's Sunday (weekly forced retrain)."""
    significant = ctx["ti"].xcom_pull(key=f"{model}_significant_drift") or False
    is_sunday   = datetime.utcnow().weekday() == 6
    if significant or is_sunday:
        logger.info(f"Will retrain {model} (drift={significant}, sunday={is_sunday})")
        return f"retrain_{model}_model"
    logger.info(f"Skipping retrain for {model} — no drift, not Sunday")
    return f"skip_retrain_{model}"


def _train_model(model: str, **ctx):
    script = f"ml.training.train_{model}_model"
    result = subprocess.run(
        ["python", "-m", script],
        cwd=PLATFORM_DIR, capture_output=True, text=True,
    )
    if result.returncode != 0:
        raise RuntimeError(f"{model} training failed:\n{result.stderr}")
    logger.info(f"{model} training complete:\n{result.stdout[-2000:]}")


def _reload_api_models(**ctx):
    """Send SIGUSR1 to the API process to hot-reload models without restart."""
    import signal
    try:
        pid_result = subprocess.run(
            ["pgrep", "-f", "uvicorn api.main:app"], capture_output=True, text=True,
        )
        if pid_result.returncode == 0 and pid_result.stdout.strip():
            pid = int(pid_result.stdout.strip().split()[0])
            os.kill(pid, signal.SIGUSR1)
            logger.info(f"Sent SIGUSR1 to API process PID={pid}")
        else:
            logger.warning("API process not found — models will load lazily on next request")
    except Exception as e:
        logger.warning(f"Could not reload API: {e}")


def _notify_complete(**ctx):
    churn_drift = ctx["ti"].xcom_pull(key="churn_significant_drift") or False
    fraud_drift  = ctx["ti"].xcom_pull(key="fraud_significant_drift") or False
    run_date     = ctx["ds"]
    logger.info(
        f"ML Pipeline complete | date={run_date} | "
        f"churn_drift={churn_drift} | fraud_drift={fraud_drift}"
    )
    # Extend here: POST to Slack webhook, send email, write to monitoring table


# ── DAG ───────────────────────────────────────────────────────────────────────

with DAG(
    dag_id="ml_pipeline",
    description="Daily ML drift check, conditional retrain, and API hot-reload",
    schedule_interval="0 8 * * *",   # 08:00 UTC = 08:00 WAT
    start_date=days_ago(1),
    catchup=False,
    default_args=default_args,
    tags=["ml", "churn", "fraud", "daily"],
    max_active_runs=1,
    doc_md=__doc__,
) as dag:

    wait_for_dbt = ExternalTaskSensor(
        task_id="wait_for_dbt_transformation",
        external_dag_id="dbt_transformation_pipeline",
        external_task_id="dbt_test",
        timeout=3600,
        poke_interval=120,
        mode="reschedule",
    )

    check_data = PythonOperator(
        task_id="check_feature_data",
        python_callable=_check_feature_data,
    )

    feature_eng = PythonOperator(
        task_id="run_feature_engineering",
        python_callable=_run_feature_engineering,
    )

    # ── Churn branch ──────────────────────────────────────────────────────────
    churn_drift = PythonOperator(
        task_id="check_churn_drift",
        python_callable=_check_drift,
        op_kwargs={"model": "churn"},
    )

    churn_branch = BranchPythonOperator(
        task_id="churn_retrain_decision",
        python_callable=_should_retrain,
        op_kwargs={"model": "churn"},
    )

    retrain_churn = PythonOperator(
        task_id="retrain_churn_model",
        python_callable=_train_model,
        op_kwargs={"model": "churn"},
    )

    skip_churn = EmptyOperator(task_id="skip_retrain_churn")

    # ── Fraud branch ──────────────────────────────────────────────────────────
    fraud_drift = PythonOperator(
        task_id="check_fraud_drift",
        python_callable=_check_drift,
        op_kwargs={"model": "fraud"},
    )

    fraud_branch = BranchPythonOperator(
        task_id="fraud_retrain_decision",
        python_callable=_should_retrain,
        op_kwargs={"model": "fraud"},
    )

    retrain_fraud = PythonOperator(
        task_id="retrain_fraud_model",
        python_callable=_train_model,
        op_kwargs={"model": "fraud"},
    )

    skip_fraud = EmptyOperator(task_id="skip_retrain_fraud")

    # ── Downstream ────────────────────────────────────────────────────────────
    reload_api = PythonOperator(
        task_id="reload_api_models",
        python_callable=_reload_api_models,
        trigger_rule="none_failed",
    )

    notify = PythonOperator(
        task_id="notify_complete",
        python_callable=_notify_complete,
        trigger_rule="none_failed",
    )

    # ── Dependencies ──────────────────────────────────────────────────────────
    wait_for_dbt >> check_data >> feature_eng

    feature_eng >> churn_drift >> churn_branch >> [retrain_churn, skip_churn]
    feature_eng >> fraud_drift  >> fraud_branch  >> [retrain_fraud, skip_fraud]

    [retrain_churn, skip_churn, retrain_fraud, skip_fraud] >> reload_api >> notify
