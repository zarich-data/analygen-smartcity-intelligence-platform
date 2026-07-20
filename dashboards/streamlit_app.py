"""
Analygen SmartCity — Streamlit Analytics Dashboard
====================================================
Self-contained analytics UI that reads from the Gold layer.
Runs locally alongside the platform stack.

Usage:
    streamlit run dashboards/streamlit_app.py
"""
import os
from datetime import date, timedelta

import duckdb
import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
import streamlit as st

# ── Config ────────────────────────────────────────────────────────────────────
st.set_page_config(
    page_title="Analygen SmartCity Intelligence",
    page_icon="🏙️",
    layout="wide",
    initial_sidebar_state="expanded",
)

MINIO_ENDPOINT = os.getenv("MINIO_ENDPOINT", "http://minio:9000")
MINIO_KEY      = os.getenv("MINIO_ACCESS_KEY", "analygen")
MINIO_SECRET   = os.getenv("MINIO_SECRET_KEY", "analygen123")
PG_CONN        = os.getenv("POSTGRES_CONN", "postgresql://analygen:analygen@postgres:5432/analygen")


@st.cache_resource
def _duckdb():
    con = duckdb.connect()
    con.execute("INSTALL httpfs; LOAD httpfs;")
    con.execute(f"""
        SET s3_endpoint=\'{MINIO_ENDPOINT.replace("http://", "")}\';
        SET s3_access_key_id=\'{MINIO_KEY}\';
        SET s3_secret_access_key=\'{MINIO_SECRET}\';
        SET s3_use_ssl=false;
        SET s3_url_style=\'path\';
    """)
    return con


@st.cache_data(ttl=300)
def _query(sql: str) -> pd.DataFrame:
    try:
        return _duckdb().execute(sql).df()
    except Exception as e:
        st.error(f"Query error: {e}")
        return pd.DataFrame()


# ── Sidebar ───────────────────────────────────────────────────────────────────
st.sidebar.image("https://via.placeholder.com/200x60?text=Analygen", width=200)
st.sidebar.title("Navigation")
page = st.sidebar.radio("View", [
    "📊 Executive Overview",
    "🏙️ City Intelligence",
    "👤 Customer Churn",
    "🚴 Rider Operations",
    "🚨 Fraud Monitor",
    "✅ Data Quality",
])

date_range = st.sidebar.date_input(
    "Date Range",
    value=(date.today() - timedelta(days=30), date.today()),
    max_value=date.today(),
)
start_date = date_range[0] if isinstance(date_range, tuple) else date_range
end_date   = date_range[1] if isinstance(date_range, tuple) and len(date_range) > 1 else date.today()

# ── Pages ─────────────────────────────────────────────────────────────────────

if page == "📊 Executive Overview":
    st.title("📊 Executive Revenue Overview")
    st.caption(f"Data range: {start_date} → {end_date} · Gold layer · WAT timezone")

    # KPI row
    kpi_sql = f"""
        SELECT
            SUM(gmv_ghs)              AS total_gmv,
            SUM(total_orders)         AS total_orders,
            AVG(completion_rate_pct)  AS avg_completion,
            SUM(platform_revenue_ghs) AS total_revenue
        FROM read_parquet(\'s3a://gold/mart_daily_revenue_summary/**/*.parquet\')
        WHERE revenue_date BETWEEN \'{start_date}\' AND \'{end_date}\'
    """
    kpi = _query(kpi_sql)

    col1, col2, col3, col4 = st.columns(4)
    if not kpi.empty:
        col1.metric("Total GMV",      f"GHS {kpi.iloc[0]['total_gmv']:,.0f}"   if kpi.iloc[0]['total_gmv'] else "—")
        col2.metric("Orders",         f"{kpi.iloc[0]['total_orders']:,.0f}"    if kpi.iloc[0]['total_orders'] else "—")
        col3.metric("Completion Rate",f"{kpi.iloc[0]['avg_completion']:.1f}%"  if kpi.iloc[0]['avg_completion'] else "—")
        col4.metric("Platform Revenue",f"GHS {kpi.iloc[0]['total_revenue']:,.0f}" if kpi.iloc[0]['total_revenue'] else "—")

    # Revenue trend
    trend_sql = f"""
        SELECT revenue_date, gmv_ghs, platform_revenue_ghs, total_orders
        FROM read_parquet(\'s3a://gold/mart_daily_revenue_summary/**/*.parquet\')
        WHERE revenue_date BETWEEN \'{start_date}\' AND \'{end_date}\'
        ORDER BY revenue_date
    """
    trend = _query(trend_sql)
    if not trend.empty:
        fig = px.area(trend, x="revenue_date", y="gmv_ghs",
                      title="Daily GMV (GHS)", labels={"gmv_ghs": "GMV (GHS)", "revenue_date": "Date"})
        st.plotly_chart(fig, use_container_width=True)


elif page == "🏙️ City Intelligence":
    st.title("🏙️ City & Regional Intelligence")
    city_sql = f"""
        SELECT city, region,
               SUM(gmv_ghs)          AS gmv,
               SUM(orders)           AS orders,
               AVG(completion_rate_pct) AS completion_pct,
               AVG(gmv_wow_growth_pct)  AS wow_growth_pct
        FROM read_parquet(\'s3a://gold/mart_regional_growth/**/*.parquet\')
        WHERE week_start >= \'{start_date}\'
        GROUP BY city, region
        ORDER BY gmv DESC
    """
    df = _query(city_sql)
    if not df.empty:
        fig = px.bar(df, x="city", y="gmv", color="region",
                     title="GMV by City", labels={"gmv": "GMV (GHS)"})
        st.plotly_chart(fig, use_container_width=True)
        st.dataframe(df, use_container_width=True)


elif page == "👤 Customer Churn":
    st.title("👤 Customer Churn Intelligence")
    churn_sql = """
        SELECT heuristic_churn_risk AS risk_tier, COUNT(*) AS customers,
               AVG(days_since_last_order) AS avg_days_inactive,
               AVG(lifetime_gmv_ghs) AS avg_ltv_ghs
        FROM read_parquet(\'s3a://gold/mart_customer_churn/**/*.parquet\')
        GROUP BY heuristic_churn_risk
        ORDER BY CASE heuristic_churn_risk
                    WHEN \'critical\' THEN 1 WHEN \'high\' THEN 2
                    WHEN \'medium\' THEN 3 ELSE 4 END
    """
    df = _query(churn_sql)
    if not df.empty:
        color_map = {"critical": "#d62728", "high": "#ff7f0e", "medium": "#ffbb78", "low": "#2ca02c"}
        fig = px.pie(df, values="customers", names="risk_tier",
                     title="Churn Risk Distribution",
                     color="risk_tier", color_discrete_map=color_map)
        st.plotly_chart(fig, use_container_width=True)
        st.dataframe(df, use_container_width=True)


elif page == "🚴 Rider Operations":
    st.title("🚴 Rider Allocation & Performance")
    alloc_sql = f"""
        SELECT city, hour_of_day,
               AVG(riders_available) AS available,
               AVG(orders_placed)    AS demand,
               AVG(demand_per_available_rider) AS ratio,
               MAX(supply_status)    AS status
        FROM read_parquet(\'s3a://gold/mart_rider_allocation/**/*.parquet\')
        WHERE allocation_date = \'{end_date}\'
        GROUP BY city, hour_of_day
        ORDER BY city, hour_of_day
    """
    df = _query(alloc_sql)
    if not df.empty:
        fig = px.line(df, x="hour_of_day", y=["available", "demand"],
                      facet_col="city", facet_col_wrap=2,
                      title="Rider Supply vs Order Demand by Hour")
        st.plotly_chart(fig, use_container_width=True)


elif page == "🚨 Fraud Monitor":
    st.title("🚨 Fraud & Risk Monitor")
    fraud_sql = f"""
        SELECT signal_date, risk_tier, COUNT(*) AS entities,
               AVG(fraud_signal_score) AS avg_score
        FROM read_parquet(\'s3a://gold/mart_fraud_signals/**/*.parquet\')
        WHERE signal_date BETWEEN \'{start_date}\' AND \'{end_date}\'
        GROUP BY signal_date, risk_tier
        ORDER BY signal_date
    """
    df = _query(fraud_sql)
    if not df.empty:
        fig = px.bar(df, x="signal_date", y="entities", color="risk_tier",
                     title="Fraud Signals by Day and Risk Tier",
                     color_discrete_map={"critical": "red", "elevated": "orange",
                                         "watch": "yellow", "normal": "green"})
        st.plotly_chart(fig, use_container_width=True)


elif page == "✅ Data Quality":
    st.title("✅ Data Quality Monitor")
    dq_sql = """
        SELECT dataset_name, layer, overall_score, completeness_score,
               uniqueness_score, freshness_score, validity_score,
               total_rows, failed_rows, run_date
        FROM quality.quality_scores
        WHERE run_date = (SELECT MAX(run_date) FROM quality.quality_scores)
        ORDER BY overall_score ASC
    """
    try:
        import psycopg2
        conn = psycopg2.connect(PG_CONN)
        df = pd.read_sql(dq_sql, conn)
        conn.close()
        def _color(val):
            if isinstance(val, (int, float)):
                if val >= 95: return "background-color: #c6efce"
                if val >= 80: return "background-color: #ffeb9c"
                return "background-color: #ffc7ce"
            return ""
        score_cols = [c for c in df.columns if "score" in c]
        st.dataframe(df.style.applymap(_color, subset=score_cols), use_container_width=True)
    except Exception as e:
        st.error(f"Cannot connect to Postgres: {e}")

# Footer
st.sidebar.markdown("---")
st.sidebar.caption("Analygen SmartCity Intelligence Platform v1.0\nGold layer · DuckDB · Plotly")
