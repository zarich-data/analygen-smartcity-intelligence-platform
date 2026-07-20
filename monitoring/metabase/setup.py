"""
Metabase Provisioning Script
=============================
Automates initial Metabase setup: creates DB connection, imports question templates.
Run once after `docker-compose up -d metabase`.

Usage:
    python monitoring/metabase/setup.py
"""
from __future__ import annotations
import logging, os, time
import httpx

log = logging.getLogger(__name__)
logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")

MB_URL   = os.getenv("METABASE_URL", "http://localhost:3030")
MB_EMAIL = os.getenv("METABASE_ADMIN_EMAIL", "admin@analygen.gh")
MB_PASS  = os.getenv("METABASE_ADMIN_PASSWORD", "Analygen2024!")

PG_HOST  = os.getenv("POSTGRES_HOST", "postgres")
PG_PORT  = int(os.getenv("POSTGRES_PORT", "5432"))
PG_DB    = os.getenv("POSTGRES_DB", "analygen")
PG_USER  = os.getenv("POSTGRES_USER", "analygen")
PG_PASS  = os.getenv("POSTGRES_PASSWORD", "analygen")


def _wait_for_metabase(timeout: int = 120):
    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            r = httpx.get(f"{MB_URL}/api/health", timeout=5)
            if r.status_code == 200 and r.json().get("status") == "ok":
                log.info("Metabase is ready")
                return
        except Exception:
            pass
        log.info("Waiting for Metabase …")
        time.sleep(5)
    raise TimeoutError("Metabase did not start in time")


def _get_setup_token() -> str:
    r = httpx.get(f"{MB_URL}/api/session/properties")
    return r.json()["setup-token"]


def _setup_metabase(token: str):
    """Complete initial Metabase setup wizard."""
    payload = {
        "token": token,
        "user": {
            "email": MB_EMAIL,
            "password": MB_PASS,
            "first_name": "Analygen",
            "last_name": "Admin",
            "site_name": "Analygen SmartCity Intelligence",
        },
        "database": {
            "engine": "postgres",
            "name": "Analygen Postgres (Gold)",
            "details": {
                "host": PG_HOST, "port": PG_PORT,
                "dbname": PG_DB, "user": PG_USER, "password": PG_PASS,
                "schema-filters-type": "inclusion",
                "schema-filters-patterns": "gold,silver",
                "ssl": False,
            },
        },
        "prefs": {"site-name": "Analygen SmartCity", "allow-tracking": False},
    }
    r = httpx.post(f"{MB_URL}/api/setup", json=payload, timeout=30)
    if r.status_code not in (200, 201):
        raise RuntimeError(f"Metabase setup failed: {r.status_code} {r.text}")
    log.info("Metabase setup complete")
    return r.json()


def _get_session_token() -> str:
    r = httpx.post(f"{MB_URL}/api/session",
                   json={"username": MB_EMAIL, "password": MB_PASS})
    return r.json()["id"]


def _create_saved_questions(session_token: str, db_id: int):
    """Create the core BI questions in Metabase."""
    headers = {"X-Metabase-Session": session_token}
    questions = [
        {
            "name": "Daily GMV — Last 30 Days",
            "display": "line",
            "dataset_query": {
                "type": "native",
                "database": db_id,
                "native": {"query": "SELECT revenue_date, gmv_ghs FROM gold.mart_daily_revenue_summary WHERE revenue_date >= CURRENT_DATE - 30 ORDER BY revenue_date"},
            },
            "visualization_settings": {"graph.metrics": ["gmv_ghs"]},
        },
        {
            "name": "Churn Risk Distribution",
            "display": "pie",
            "dataset_query": {
                "type": "native",
                "database": db_id,
                "native": {"query": "SELECT heuristic_churn_risk, COUNT(*) AS customers FROM gold.mart_customer_churn GROUP BY heuristic_churn_risk"},
            },
            "visualization_settings": {},
        },
        {
            "name": "Top Cities by GMV This Week",
            "display": "bar",
            "dataset_query": {
                "type": "native",
                "database": db_id,
                "native": {"query": "SELECT city, SUM(gmv_ghs) AS gmv FROM gold.mart_regional_growth WHERE week_start = DATE_TRUNC('week', CURRENT_DATE) GROUP BY city ORDER BY gmv DESC LIMIT 10"},
            },
            "visualization_settings": {},
        },
        {
            "name": "Fraud Signals — Critical Entities Today",
            "display": "table",
            "dataset_query": {
                "type": "native",
                "database": db_id,
                "native": {"query": "SELECT entity_id, entity_type, fraud_signal_score, risk_tier FROM gold.mart_fraud_signals WHERE signal_date = CURRENT_DATE AND risk_tier IN ('critical','elevated') ORDER BY fraud_signal_score DESC LIMIT 50"},
            },
            "visualization_settings": {},
        },
    ]

    for q in questions:
        r = httpx.post(f"{MB_URL}/api/card", json=q, headers=headers, timeout=15)
        if r.status_code in (200, 202):
            log.info(f"  Created question: {q['name']}")
        else:
            log.warning(f"  Failed to create '{q['name']}': {r.status_code}")


if __name__ == "__main__":
    _wait_for_metabase()
    token = _get_setup_token()
    if not token:
        log.info("Setup already completed — just adding questions")
        session = _get_session_token()
        _create_saved_questions(session, db_id=1)
    else:
        result   = _setup_metabase(token)
        session  = _get_session_token()
        db_id    = 1
        _create_saved_questions(session, db_id)
    log.info(f"Metabase provisioned: {MB_URL}")
