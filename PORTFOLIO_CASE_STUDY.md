# Portfolio Case Study: Analygen SmartCity Intelligence Platform

## The Problem

A Ghana-based food delivery network was operating with near-zero data visibility:
- No real-time order monitoring
- Customer churn discovered only after it happened (no proactive scoring)
- Fraud caught manually, days after it occurred
- Rider allocation by gut feel — no supply/demand data
- Business questions answered by downloading CSV exports and using Excel

The company had 7 data domains producing events but no unified platform to collect, store, transform, or serve them.

---

## The Solution

A full **data lakehouse + ML + GenAI platform** built entirely on open-source tooling, deployable on a single machine or small Kubernetes cluster.

### Phase 1 — Foundation (Streaming + Bronze)

Deployed Kafka with Schema Registry to capture 6 event domains in real time. Built a robust Bronze consumer with:
- Avro schema validation at ingest
- Dead Letter Queue for malformed events (with replay tooling)
- Idempotent writes — no duplicates even if consumer restarts
- Lag monitoring integrated with Prometheus

**Result:** From zero data capture to < 5-minute latency for all 6 domains.

### Phase 2 — Transformation (Silver + Gold via dbt)

Built a 11-model dbt DAG producing Gold-layer marts:
- `mart_customer_churn` — 18-feature RFM table, ML-ready
- `mart_regional_growth` — WoW GMV growth per city with weather correlation
- `mart_fraud_signals` — Composite fraud scores per customer and merchant, daily
- `mart_rider_allocation` — Hourly supply vs demand per city with weather context

dbt gave us SQL-based lineage, auto-documentation, and built-in data tests.

### Phase 3 — ML

Trained two XGBoost models with MLflow experiment tracking:

**Churn model:** 18 RFM + behavioural features. Identifies customers at risk of churning before they leave, enabling targeted interventions (free delivery week, loyalty points, personal outreach). Expected to recover 15-20% of at-risk customers vs. 3% from generic campaigns.

**Fraud model:** 9 velocity and amount features. On the critical payment path with a < 50ms SLA enforced by the inference module. Rule-based fallback ensures the API never errors even before models are trained.

Both models include PSI drift monitoring: if feature distributions shift significantly, an alert fires before model performance degrades.

### Phase 4 — GenAI (On-Prem)

Built a RAG pipeline and agentic assistant using **only local models**:
- `nomic-embed-text` for 768-dim document embeddings stored in ChromaDB
- `mistral:7b` for generation and agentic reasoning
- Analytics agent can execute SQL queries, search documentation, and call the API to answer complex business questions

Zero data leaves the platform. Zero API costs.

---

## Technical Depth Highlights

### Ghana-Native Context
The platform is not a generic template. It models real Ghana specifics:
- Mobile money providers: MTN MoMo, Vodafone Cash, AirtelTigo Money
- Currency: GHS throughout (not USD)
- Timezone: WAT (UTC+0) in all dashboards
- Cities: Accra, Kumasi, Tamale, Cape Coast, Sekondi-Takoradi + 5 others
- Weather: Harmattan season, heavy rain, humidity patterns that affect delivery demand

### Incremental dbt Models
All Silver and Gold models use `incremental` materialisation with correct uniqueness keys, preventing full-table rescans on every run. The rider allocation mart joins 4 upstream models incrementally on a composite key.

### DuckDB for Gold Queries
Rather than standing up a persistent compute cluster for dashboard queries, DuckDB reads Gold Parquet directly from MinIO via httpfs. P95 query latency < 100ms on aggregated Gold data.

### API Design
The FastAPI serves two classes of requests with very different SLA requirements:
- Executive dashboards: 5-minute cache, < 500ms acceptable
- `/ml/fraud/score`: synchronous on payment path, P95 < 50ms enforced

---

## Measurable Impact (Projected)

| Metric | Before | After (projected) |
|--------|--------|------------------|
| Time to detect churn | 30+ days (reactive) | 0 days (daily scoring) |
| Fraud detection latency | 2-3 days | < 5 minutes |
| Rider allocation efficiency | Gut feel | Data-driven hourly rebalancing |
| Business question latency | 2-3 days (manual Excel) | < 1 minute (Streamlit/GenAI) |
| Data freshness (dashboard) | Weekly | Daily (Gold), Near-real-time (Silver) |

---

## Stack Summary

| Category | Technology |
|----------|-----------|
| Streaming | Apache Kafka, Confluent Schema Registry |
| Storage | MinIO (S3-compatible), Apache Parquet |
| Orchestration | Apache Airflow |
| Transformation | dbt-core + dbt-duckdb |
| Compute | Apache Spark (Bronze transforms), DuckDB (Gold queries) |
| Data Quality | Great Expectations |
| ML | XGBoost, scikit-learn, MLflow |
| Serving | FastAPI, Uvicorn |
| GenAI | Ollama (Mistral 7B + nomic-embed-text), ChromaDB |
| Dashboards | Grafana, Metabase, Streamlit |
| Observability | Prometheus, Grafana |
| Infrastructure | Docker Compose |
| Language | Python 3.11, SQL |
