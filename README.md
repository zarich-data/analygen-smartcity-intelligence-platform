# 🏙️ Analygen SmartCity Intelligence Platform

> **End-to-end data & ML platform** for a Ghana food delivery network —  
> real-time streaming → lakehouse → dbt transforms → ML models → dashboards → GenAI assistant.  
> 100% local, 100% open-source, zero paid APIs.

---

## Architecture at a Glance

```
Producers (6 domains)
   │  orders · payments · mobile money · GPS · weather · clickstream
   ▼
Kafka + Schema Registry + DLQ
   │
   ▼
Bronze Layer (MinIO Parquet) ← immutable raw events
   │  dbt staging models
   ▼
Silver Layer (MinIO Parquet) ← cleaned, typed, deduplicated
   │  dbt intermediate + mart models
   ▼
Gold Layer (MinIO Parquet)
   ├── mart_daily_revenue_summary
   ├── mart_customer_churn         → Churn XGBoost model
   ├── mart_regional_growth        → City intelligence
   ├── mart_fraud_signals          → Fraud XGBoost model
   └── mart_rider_allocation       → Operations dashboard
         │
         ▼
FastAPI + DuckDB       Grafana · Metabase · Streamlit
         │
         ▼
GenAI Layer (Ollama + ChromaDB)
   RAG pipeline · Analytics agent · Document embedder
```

---

## What's Inside

| Layer | Technology | Status |
|-------|-----------|--------|
| **Streaming** | Kafka 3.x, Schema Registry, DLQ replay | ✅ Complete |
| **Ingestion** | Bronze consumer, 6 domain producers | ✅ Complete |
| **Transformation** | dbt (11 models: 5 staging, 2 intermediate, 4 marts) | ✅ Complete |
| **Data Quality** | Great Expectations (4 suites) | ✅ Complete |
| **Orchestration** | Airflow DAGs | ✅ Complete |
| **ML — Churn** | XGBoost, feature engineering, MLflow | ✅ Complete |
| **ML — Fraud** | XGBoost, rule-based fallback, MLflow | ✅ Complete |
| **ML Monitoring** | PSI drift detection, drift log | ✅ Complete |
| **API** | FastAPI, /ml/churn/score, /ml/fraud/score | ✅ Complete |
| **GenAI** | Ollama (Mistral), ChromaDB, RAG, Agent | ✅ Complete |
| **Dashboards** | Grafana (4 dashboards), Streamlit | ✅ Complete |
| **Tests** | Unit, integration, API, dbt | ✅ Complete |
| **Docs** | SETUP_GUIDE, ARCHITECTURE, DATA_FLOW, TROUBLESHOOTING | ✅ Complete |

---

## Quick Start

```bash
# 1. Configure
cp .env.example .env && vim .env

# 2. Start stack
docker-compose up -d

# 3. Initialise dbt
cd dbt && dbt seed && dbt run && dbt test && cd ..

# 4. Start data generation
python -m kafka.producers.multi_topic_producer

# 5. Open dashboards
open http://localhost:3000    # Grafana
open http://localhost:8000/docs  # API
streamlit run dashboards/streamlit_app.py
```

Full instructions → **[docs/SETUP_GUIDE.md](docs/SETUP_GUIDE.md)**

---

## Data Domains

| Domain | Volume | Key Metrics |
|--------|--------|-------------|
| **Orders** | ~5,000/day | GMV, completion rate, delivery time |
| **Payments** | ~5,000/day | Success rate, provider mix, fee revenue |
| **Mobile Money** | ~3,000/day | MoMo provider share, failed tx rate |
| **Rider GPS** | ~2M pings/day | Utilisation, speed, coverage |
| **Weather** | ~240/day (hourly × 10 cities) | Rainfall impact on demand |
| **Clickstream** | ~50,000/day | Funnel conversion, bounce rate |

---

## ML Models

### Churn Prediction (`/ml/churn/score`)
- **Algorithm:** XGBoost (18 RFM + behavioural features)
- **Target:** Customer churned if no order in 60 days
- **Training:** `python ml/training/train_churn_model.py`
- **Monitoring:** PSI drift detection daily via `ml/monitoring/drift_monitor.py`

### Fraud Detection (`/ml/fraud/score`)
- **Algorithm:** XGBoost (9 velocity + amount features) with rule-based fallback
- **Target:** fraud_signal_score ≥ 50
- **SLA:** P95 < 50ms (on critical payment path)
- **Training:** `python ml/training/train_fraud_model.py`

---

## GenAI Stack (On-Prem)

No paid APIs. Everything runs locally.

```bash
# Start GenAI services
docker-compose -f docker-compose.yml -f genai/docker-compose.genai.yml up -d

# Ask the RAG assistant
python genai/rag/rag_pipeline.py "What does mart_rider_allocation track?"

# Run the analytics agent
python genai/agents/analytics_agent.py "What is the churn rate in Kumasi?"
```

**Models used:**
- `mistral:7b` — reasoning, SQL generation, Q&A
- `nomic-embed-text` — 768-dim document embeddings

---

## dbt Models

```
staging/
  stg_orders.sql            # Orders (existing)
  stg_payments.sql          # ← new
  stg_mobile_money.sql      # ← new
  stg_riders_gps.sql        # ← new
  stg_weather.sql           # ← new
  stg_clickstream.sql       # ← new

intermediate/
  int_orders_enriched.sql   # (existing)
  int_rider_performance.sql # ← new — daily rider KPIs
  int_customer_funnel.sql   # ← new — app → order funnel

marts/
  mart_daily_revenue_summary.sql  # (existing)
  mart_customer_churn.sql         # ← new — RFM + churn label
  mart_regional_growth.sql        # ← new — WoW city growth
  mart_fraud_signals.sql          # ← new — composite fraud score
  mart_rider_allocation.sql       # ← new — supply vs demand

seeds/
  ghana_regions.csv
  ghana_cities.csv
  payment_providers.csv
```

---

## Services

| Service | Port | Purpose |
|---------|------|---------|
| Kafka | 9092 | Streaming backbone |
| MinIO | 9000/9001 | Lakehouse storage |
| PostgreSQL | 5432 | Metadata, Airflow backend |
| Airflow | 8080 | Pipeline orchestration |
| FastAPI | 8000 | Analytics + ML API |
| Grafana | 3000 | Operational dashboards |
| Metabase | 3030 | Business BI |
| Prometheus | 9090 | Metrics collection |
| MLflow | 5000 | ML experiment tracking |
| Ollama | 11434 | Local LLM inference |
| ChromaDB | 8001 | Vector store (RAG) |

---

## Running Tests

```bash
pytest tests/unit/          -v              # Data generator + pipeline unit tests
pytest tests/api/           -v              # FastAPI endpoint tests
pytest tests/integration/   -v --timeout=60 # Kafka→Bronze integration
pytest tests/dbt/           -v              # dbt compile + model tests
```

---

## Docs

- [Setup Guide](docs/SETUP_GUIDE.md)
- [Architecture](docs/ARCHITECTURE.md)
- [Data Flow](docs/DATA_FLOW.md)
- [Troubleshooting](docs/TROUBLESHOOTING.md)
- [GitHub Setup](docs/GITHUB_SETUP.md)
- [Architecture Decisions](docs/adrs/architecture_decisions.md)
- [Kafka Consumer Runbook](docs/runbooks/kafka_consumer_runbook.md)

---

## Portfolio Context

This platform demonstrates production-grade data engineering competencies:

- **Streaming at scale** — 6 Kafka topics, Schema Registry, DLQ, consumer lag monitoring
- **Medallion lakehouse** — Bronze/Silver/Gold on MinIO with incremental dbt transforms
- **ML in production** — XGBoost models with MLflow tracking, drift monitoring, fallback logic
- **GenAI engineering** — RAG pipeline + agentic tool use, 100% on-prem
- **Observability** — Prometheus metrics, Grafana dashboards, GE data quality suites
- **Ghana-native context** — MoMo providers (MTN/Vodafone/AirtelTigo), GHS currency, WAT timezone, city/region reference data

See [PORTFOLIO_CASE_STUDY.md](PORTFOLIO_CASE_STUDY.md) for narrative context.
