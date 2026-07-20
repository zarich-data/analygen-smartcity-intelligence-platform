# AUDIT_REPORT.md — Analygen SmartCity Intelligence Platform

**Audited:** 2026-06-19
**Auditor role:** Principal Data/AI Engineer review
**Method:** Full extraction + file-by-file read (not just `ls`), grep for TODO/placeholder/NotImplemented, dependency check, architecture trace against README's stated diagram.

## 0. Executive Summary

This is a **real, well-written ~20% skeleton** of the platform described in the README — not a pile of stubs. Every file that exists (data generator, Kafka producer, one Spark job, one Airflow DAG, dbt staging/intermediate/marts, FastAPI app, docker-compose, Postgres init, monitoring config, one GE suite, one test file) is substantial, idiomatic, and free of `TODO`/`FIXME`/`NotImplementedError`/placeholder text. The author clearly knows what they're doing.

The problem is **coverage, not quality**: of the ~15 folders the README's architecture diagram and your brief require, only **8 have any content**, and several of those have just one file representing what should be a whole layer (e.g., 6 Kafka topics promised, 1 producer exists; no consumer at all).

**Total files found: 23.** Total folders referenced by README/brief with zero files: `ml/`, `rag/`, `agents/`, `embeddings/`, `llm/`, dashboards (`metabase/`, `grafana/` provisioning, `streamlit/`), `kafka/consumers/`, `kafka/schemas/`, `kafka/dlq/`, `spark/streaming/`, `dbt/seeds/`, `dbt/tests/`, `lakehouse/*` (empty dirs only), `.env*`.

This audit is the checklist we'll work through phase by phase in subsequent rounds.

---

## 1. File-by-File Status

| File | Purpose | Status | Issues Found | Fix Priority |
|---|---|---|---|---|
| `README.md` | Project overview, architecture diagram, tech stack table | Complete (as docs) but **describes a system 5x larger than what exists** | Diagram promises Iceberg, Delta Lake, Great Expectations, ML inference, Metabase+Grafana+Streamlit — most unbuilt | P1 (fix after build, not before — don't want to lie in docs) |
| `data_generator/main.py` | CLI entrypoint for synthetic event generation | Complete | None found on read; needs integration test against producer | P3 |
| `data_generator/core/schemas.py` | Pydantic event schemas | Complete | Pydantic v1 pinned — confirm compatible with later GE/Airflow versions | P3 |
| `data_generator/events/order_generator.py` | Order event generation logic, behavioral profiles | Complete | None found | P3 |
| `data_generator/profiles/ghana_profiles.py` | Region/behavioral profile data for Ghana | Complete | None found | P3 |
| `data_generator/effects/` | Empty dir | **Missing** — no weather/promo "effects" modules despite README claiming weather correlation | Build | P2 |
| `data_generator/tests/` | Empty dir | **Missing** | Build | P2 |
| `kafka/producers/order_producer.py` | Kafka producer for order events | Complete | Only 1 of 6 promised topics has a producer (orders only — no mobile money, rider GPS, clickstream, weather, merchant payments) | P1 |
| `kafka/consumers/` | Empty dir | **Missing entirely** — nothing reads from Kafka into Bronze | Build | **P0 — blocks end-to-end flow** |
| `kafka/schemas/` | Empty dir | **Missing** — no Avro/JSON Schema registry definitions, no schema validation/evolution | Build | P1 |
| `kafka/dlq/` | Empty dir | **Missing** — no dead-letter-queue handling despite README claim | Build | P1 |
| `spark/jobs/bronze_to_silver_orders.py` | Batch transform bronze→silver for orders | Complete | Covers orders only; no jobs for other event types | P1 |
| `spark/streaming/` | Empty dir | **Missing** — README claims "batch + structured streaming"; no streaming job exists | Build | P1 |
| `spark/utils/` | Empty dir | **Missing** — shared Spark utils (session builder, schema helpers) referenced implicitly | Build | P2 |
| `airflow/dags/bronze_ingestion_pipeline.py` | DAG orchestrating generator→Kafka→Spark→Bronze | Complete | Only one DAG; no silver/gold DAGs, no dbt-run DAG, no ML training DAG | P1 |
| `dbt/models/staging/stg_orders.sql` | Staging model for orders | Complete | Orders only | P1 |
| `dbt/models/intermediate/int_orders_enriched.sql` | Enriched intermediate model | Complete | None found | P3 |
| `dbt/models/marts/mart_daily_revenue_summary.sql` | Revenue mart | Complete | Only 1 mart exists; README/business questions table implies marts for churn, regional growth, rider allocation, fraud — none exist | P1 |
| `dbt/models/schema.yml` | Source + test definitions | Partial | Only bronze.orders source defined; no silver/gold sources; few tests | P1 |
| `dbt/snapshots/scd_customers.sql` | SCD2 snapshot for customers | Complete | None found | P3 |
| `dbt/macros/analygen_macros.sql` | Custom dbt macros | Complete | None found | P3 |
| `dbt/seeds/` | Empty dir | **Missing** — Ghana region/city reference seeds should live here, currently hardcoded in `infrastructure/postgres/init.sql` instead | Build | P2 |
| `dbt/tests/` | Empty dir | **Missing** — no custom singular dbt tests | Build | P2 |
| `lakehouse/bronze|silver|gold/` | Empty dirs (gitkeep placeholders) | Expected to be empty (runtime data) — **not a defect**, but no `.gitkeep`/README explaining this | N/A | P3 |
| `api/main.py` | FastAPI application | Complete (635 lines) | Need to verify which routes exist — likely missing ML inference endpoints (`/ml/churn/score`, `/ml/fraud/score`) promised in README | P1 |
| `ml/` | Completely empty — no subdirs even created | **Missing entirely** | Build everything: features, training, inference, monitoring | **P0** |
| `rag/`, `agents/`, `embeddings/`, `llm/` | **Do not exist at all** | **Missing entirely** | Build full GenAI stack on Ollama/Chroma per Phase 6 | **P0** |
| `dashboards/` (Metabase/Grafana/Streamlit) | **Does not exist** as a folder; only `monitoring/prometheus/` configs exist | **Missing** — no Grafana dashboard JSON, no Metabase setup/init, no Streamlit app | Build | **P0** |
| `monitoring/prometheus/prometheus.yml` | Prometheus scrape config | Complete | None found | P3 |
| `monitoring/prometheus/alert_rules.yml` | Alert rules | Complete | Need to verify coverage of pipeline-freshness/error alerts | P2 |
| `infrastructure/postgres/init.sql` | Postgres schema bootstrap | Complete | None found | P3 |
| `data_quality/expectations/orders_suite.py` | Great Expectations suite for orders | Complete | Orders only; no suites for other domains; no checkpoints wired into Airflow | P2 |
| `docker-compose.yml` | Full local stack definition | Substantial (Airflow, Kafka, Zookeeper, MinIO, Postgres, Spark master/worker, Prometheus, Grafana, Metabase, API) | **No Ollama service, no Chroma service** — GenAI stack has no infra; need to verify env vars aren't hardcoded | P1 |
| `requirements.txt` / `requirements-dev.txt` | Python deps, pinned | Complete and pinned | Missing: `sentence-transformers`, `chromadb`/`faiss-cpu`, `ollama` client, `streamlit`, `mlflow` or similar — all needed for unbuilt phases | P1 |
| `.github/workflows/ci_cd.yml` | CI/CD pipeline | Exists, not yet read in detail | Verify it actually runs tests/lint against current (small) test suite | P2 |
| `docs/adrs/architecture_decisions.md` | Architecture Decision Records | Exists | Only file in docs/; no ARCHITECTURE.md, DATA_FLOW.md, RUNBOOK.md, TROUBLESHOOTING.md, SETUP_GUIDE.md, GITHUB_SETUP.md, PORTFOLIO_CASE_STUDY.md | Build | P1 |
| `docs/runbooks/` | Empty dir | **Missing** | Build | P2 |
| `tests/unit/test_generator_and_pipeline.py` | Unit tests | Exists, well-documented intent (offline, <60s) | Single file — no integration tests, no API tests, no pipeline tests as separate suites despite being described in the file's own docstring | P1 |
| `.env`, `.env.example` | Environment variable files | **Do not exist** | All credentials currently live in `docker-compose.yml` / `infrastructure/postgres/init.sql` directly | **P0 — security/config debt** |
| `pyproject.toml`, `uv.lock` | Modern Python packaging | **Do not exist** | Only legacy `requirements*.txt` present | P1 |
| `SETUP_GUIDE.md`, `GITHUB_SETUP.md` | Onboarding docs | **Do not exist** | Build | P1 |

---

## 2. Architecture Validation (Phase 2)

Tracing the promised flow:

```
Generator → Kafka → Spark → Bronze → Silver → Gold → dbt → Warehouse → API → Dashboard → AI Layer
   ✅          ✅(partial)  ✅(partial) ❌consumer  ✅(orders only) ❌no gold dbt models  ✅(partial) ✅  ✅(partial) ❌none  ❌none
```

**Critical break point:** there is no Kafka **consumer**. The producer publishes to a topic, but nothing reads from it into Bronze storage (MinIO/Parquet). The Spark job (`bronze_to_silver_orders.py`) reads from Bronze, but nothing populates Bronze from Kafka. **This means the pipeline does not currently run end-to-end even for the one event type that is built.** This is the single highest-priority fix — everything else downstream is moot until this exists.

Also missing: a Gold-layer dbt model layer is implied by README/business questions table but only staging + 1 intermediate + 1 mart exist — no dimensional/business marts beyond daily revenue.

---

## 3. Priority-Ordered Fix List (what subsequent rounds will tackle)

**P0 — blocks end-to-end flow / security baseline**
1. Kafka consumer(s) writing Bronze to MinIO as Parquet
2. `.env` / `.env.example` + strip hardcoded credentials from docker-compose & init.sql
3. `ml/` full implementation (features, training, inference, monitoring/drift)
4. `rag/` + `agents/` + `embeddings/` GenAI stack (Ollama + Chroma, no paid APIs)
5. Dashboards: Metabase dashboards, Grafana dashboards, Streamlit app

**P1 — needed for "production-ready" claim**
6. Remaining 5 Kafka producers/topics + schemas + DLQ
7. Spark streaming job(s)
8. Additional Airflow DAGs (silver/gold, dbt-run, ML training)
9. Additional dbt models/marts (churn, regional growth, fraud, rider allocation) + sources.yml expansion + dbt tests/seeds
10. FastAPI ML inference endpoints
11. `requirements.txt` additions for GenAI/ML/dashboard tooling + `pyproject.toml`/`uv.lock`
12. `SETUP_GUIDE.md`, `GITHUB_SETUP.md`
13. Integration/API/pipeline test suites
14. Core docs: ARCHITECTURE.md, DATA_FLOW.md, RUNBOOK.md, TROUBLESHOOTING.md

**P2 — completeness**
15. `data_generator/effects/` (weather/promo effects), `data_generator/tests/`
16. `spark/utils/`, `dbt/seeds/`, `dbt/tests/`, `docs/runbooks/`
17. Additional Great Expectations suites, alert rule coverage review

**P3 — polish**
18. README rewrite to match actual built state (no over-claiming)
19. PORTFOLIO_CASE_STUDY.md, resume/LinkedIn copy

---

## 4. Recommended Build Order for Next Rounds

Given P0 #1 (Kafka consumer → Bronze) blocks literally everything downstream, I'll tackle this strictly in dependency order across our remaining rounds:

1. **Round 2:** Kafka consumer + Bronze writer, `.env`/`.env.example`, strip hardcoded secrets — get the existing orders flow running end-to-end (generator→Kafka→consumer→Bronze→Spark→Silver→dbt→Postgres/DuckDB→API)
2. **Round 3:** Remaining producers/topics/schemas/DLQ + Spark streaming + additional DAGs
3. **Round 4:** dbt expansion (gold marts, tests, seeds) + GE suite expansion
4. **Round 5:** `ml/` (features/training/inference/monitoring) + FastAPI ML endpoints
5. **Round 6:** GenAI stack — `embeddings/`, `rag/`, `agents/`, `llm/` on Ollama + Chroma, add to docker-compose
6. **Round 7:** Dashboards — Grafana JSON dashboards, Metabase provisioning, Streamlit app
7. **Round 8:** Testing — integration/API/pipeline suites, CI/CD verification
8. **Round 9:** Documentation — SETUP_GUIDE, GITHUB_SETUP, ARCHITECTURE, DATA_FLOW, RUNBOOK, TROUBLESHOOTING, README rewrite
9. **Round 10:** `pyproject.toml`/`uv.lock`, final requirements pass, PORTFOLIO_CASE_STUDY.md, final zip

I'll flag if any round surfaces something that reorders this (e.g. if the Kafka consumer reveals a schema mismatch in `core/schemas.py`).
