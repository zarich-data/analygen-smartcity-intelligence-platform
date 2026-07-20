# Analygen SmartCity Intelligence Platform — Setup Guide

## Prerequisites

| Tool | Minimum Version | Purpose |
|------|----------------|---------|
| Docker Desktop | 24.x | Container runtime |
| Docker Compose | 2.x | Stack orchestration |
| Python | 3.11+ | Local scripts & dbt |
| Git | 2.x | Version control |

**Hardware:** 8 GB RAM minimum (16 GB recommended for full GenAI stack).

---

## 1. Clone & Configure

```bash
git clone <repo-url>
cd analygen-smartcity-intelligence-platform
cp .env.example .env
# Edit .env — set passwords, Fernet key, etc.
```

Generate a Fernet key for Airflow:
```bash
python -c "from cryptography.fernet import Fernet; print(Fernet.generate_key().decode())"
```

---

## 2. Start Core Stack

```bash
# Pull all images (first time: ~5 min)
docker-compose pull

# Start infrastructure services first
docker-compose up -d zookeeper kafka postgres minio

# Wait ~30s, then start application services
docker-compose up -d airflow-webserver airflow-scheduler spark-master

# Start observability
docker-compose up -d prometheus grafana metabase

# Start the API
docker-compose up -d api
```

Verify everything is running:
```bash
docker-compose ps
# All services should show "healthy" or "running"
```

---

## 3. Initialise the Lakehouse

```bash
# Create MinIO buckets
docker exec analygen_minio mc alias set minio http://localhost:9000 analygen analygen123
docker exec analygen_minio mc mb minio/bronze minio/silver minio/gold minio/checkpoints

# Run Postgres migrations
docker exec analygen_postgres psql -U analygen -d analygen -f /docker-entrypoint-initdb.d/init.sql
```

---

## 4. Install Python Dependencies

```bash
python -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt
pip install -r requirements-dev.txt
```

---

## 5. Run dbt

```bash
cd dbt
dbt deps          # install dbt-utils
dbt seed          # load reference CSVs (regions, cities, providers)
dbt run           # build all models
dbt test          # run all tests
dbt docs generate && dbt docs serve  # open docs at localhost:8080
cd ..
```

---

## 6. Start Data Generation

```bash
# Start multi-domain Kafka producers (orders, payments, mobile money, weather, clickstream, GPS)
docker-compose up -d kafka-producer

# Or run locally for development:
python -m kafka.producers.multi_topic_producer
```

---

## 7. Train ML Models

```bash
# Build feature matrices (requires Gold layer data)
python ml/features/feature_engineering.py --mode all

# Train churn model
python ml/training/train_churn_model.py

# Train fraud model
python ml/training/train_fraud_model.py
```

---

## 8. (Optional) Start GenAI Stack

```bash
docker-compose -f docker-compose.yml -f genai/docker-compose.genai.yml up -d ollama chromadb

# Wait for Ollama to start (~30s), then pull models
docker exec analygen_ollama ollama pull mistral
docker exec analygen_ollama ollama pull nomic-embed-text

# Embed platform docs into ChromaDB
python genai/embeddings/document_embedder.py --source docs/
python genai/embeddings/document_embedder.py --source dbt/models/

# Test RAG
python genai/rag/rag_pipeline.py "What does mart_customer_churn compute?"
```

---

## 9. Access Services

| Service | URL | Credentials |
|---------|-----|-------------|
| Airflow | http://localhost:8080 | admin / admin |
| MinIO Console | http://localhost:9001 | analygen / analygen123 |
| Grafana | http://localhost:3000 | admin / admin |
| Metabase | http://localhost:3030 | setup on first visit |
| FastAPI Docs | http://localhost:8000/docs | — |
| Streamlit | http://localhost:8501 | `streamlit run dashboards/streamlit_app.py` |
| MLflow | http://localhost:5000 | — |
| Prometheus | http://localhost:9090 | — |

---

## 10. Run Tests

```bash
# Unit tests
pytest tests/unit/ -v

# API tests (requires stack running)
pytest tests/api/ -v

# Integration tests (requires full stack)
pytest tests/integration/ -v --timeout=60

# dbt tests
pytest tests/dbt/ -v
```
