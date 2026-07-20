# Analygen SmartCity Intelligence Platform — Architecture

## System Overview

```
┌─────────────────────────────────────────────────────────────────┐
│                     DATA SOURCES                                │
│  Food Orders · Payments · Mobile Money · GPS · Weather · Clicks │
└─────────────────────────┬───────────────────────────────────────┘
                          │ Kafka Topics (6 domains)
                          ▼
┌─────────────────────────────────────────────────────────────────┐
│                   STREAMING LAYER                               │
│  Kafka (Confluent) + Schema Registry + DLQ + Bronze Consumer   │
└─────────────────────────┬───────────────────────────────────────┘
                          │ Parquet files
                          ▼
┌─────────────────────────────────────────────────────────────────┐
│                  BRONZE LAYER (MinIO)                           │
│  Immutable raw events · Partitioned by date · 7-year retention │
└─────────────────────────┬───────────────────────────────────────┘
                          │ dbt + Spark transforms
                          ▼
┌─────────────────────────────────────────────────────────────────┐
│                  SILVER LAYER (MinIO)                           │
│  Cleaned · Type-cast · Deduplicated · dbt staging models        │
└─────────────────────────┬───────────────────────────────────────┘
                          │ dbt intermediate + mart models
                          ▼
┌─────────────────────────────────────────────────────────────────┐
│                   GOLD LAYER (MinIO)                            │
│  Aggregated marts · Churn · Fraud · Regional · Rider Allocation │
└────────┬────────────────┴──────────────────────┬───────────────┘
         │                                        │
         ▼                                        ▼
┌────────────────┐                    ┌───────────────────────────┐
│   ML LAYER     │                    │     SERVING LAYER         │
│  Churn model   │                    │  FastAPI /ml/* /analytics/ │
│  Fraud model   │◄───────────────────│  DuckDB (query Gold)      │
│  Drift monitor │                    │  Grafana dashboards        │
│  MLflow        │                    │  Metabase BI               │
└────────────────┘                    │  Streamlit app             │
                                      └───────────────────────────┘
                                               │
                                               ▼
                                    ┌──────────────────────┐
                                    │    GENAI LAYER       │
                                    │  Ollama (Mistral)    │
                                    │  ChromaDB (vectors)  │
                                    │  RAG pipeline        │
                                    │  Analytics agent     │
                                    └──────────────────────┘
```

## Key Design Decisions

### 1. DuckDB for Gold Layer Queries
The Gold layer is Parquet on MinIO. DuckDB reads it directly via `httpfs`, giving sub-second queries on aggregated data without a persistent compute cluster.

### 2. Medallion Architecture
Bronze = immutable raw. Silver = cleaned, typed, deduplicated. Gold = business-ready aggregates. Each layer is independently queryable.

### 3. dbt as the Transformation Core
All Silver→Gold logic lives in dbt. This gives us: SQL-based lineage, automatic documentation, built-in tests, and incremental materialisation.

### 4. On-Prem GenAI
All LLM inference runs locally via Ollama. No data leaves the platform. `nomic-embed-text` for 768-dim embeddings; `mistral:7b` for generation.

### 5. Schema Registry
All Kafka topics use Avro schemas registered in Confluent Schema Registry, preventing schema drift from breaking downstream consumers.

## Data Flow

1. `multi_topic_producer.py` → 6 Kafka topics
2. `bronze_consumer.py` → deserialises, validates, writes Parquet to MinIO `/bronze/`
3. Airflow `bronze_ingestion_pipeline` DAG → triggers consumer, monitors lag
4. Airflow `dbt_transformation_pipeline` DAG → runs dbt staging → intermediate → marts
5. Gold Parquet available in MinIO `/gold/` for DuckDB queries
6. FastAPI reads Gold via DuckDB; ML models score in-process
7. Grafana provisioned dashboards query FastAPI + direct Postgres
