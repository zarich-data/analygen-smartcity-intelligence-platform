# Architecture Decision Records (ADRs)
## Analygen SmartCity Intelligence Platform

ADRs document the key decisions made during platform design.
They answer: "Why does the system look like this?"
Every entry is a real conversation piece for Staff-level interviews.

---

## ADR-001: Delta Lake as Primary Table Format

**Date**: 2024-01-15
**Status**: Accepted
**Deciders**: Platform Architecture Team

### Context
We need a table format for the Lakehouse that supports:
- ACID transactions (concurrent writers from Airflow + Spark)
- Schema evolution (Kafka producers change schemas)
- Time travel (auditing, ML training data snapshots)
- MERGE operations (SCD Type 2, late-arriving data)
- Efficient reads from BI tools

Candidates evaluated: Delta Lake, Apache Iceberg, Apache Hudi

### Decision
**Delta Lake** for the primary lakehouse format.
**Apache Iceberg** for the weather/traffic domain (to demonstrate multi-format knowledge).

### Rationale
| Criterion | Delta Lake | Iceberg | Hudi |
|---|---|---|---|
| Spark integration maturity | ★★★★★ | ★★★★☆ | ★★★★☆ |
| MERGE performance | ★★★★★ | ★★★★☆ | ★★★★★ |
| Community tooling | ★★★★★ | ★★★★☆ | ★★★☆☆ |
| DuckDB read support | ★★★★★ | ★★★★★ | ★★★☆☆ |
| Multi-engine support | ★★★☆☆ | ★★★★★ | ★★★☆☆ |

Delta Lake wins on Spark integration and MERGE semantics, which is our primary
workload. Iceberg wins on multi-engine neutrality, which matters more at companies
with diverse query engines. For this platform, Spark is the primary engine.

### Consequences
- Positive: Native MERGE for SCD Type 2, Z-ORDER for query optimization
- Negative: Less engine-neutral than Iceberg (if we add Trino later, we'd need to migrate)
- Mitigation: Use Iceberg on one domain so the portfolio demonstrates knowledge of both

---

## ADR-002: DuckDB for Gold Layer Analytics in the API

**Date**: 2024-01-20
**Status**: Accepted

### Context
The FastAPI analytics endpoints need to query the Gold layer (Parquet on MinIO).
Options: PostgreSQL (load data in), Spark (spin up session), DuckDB (in-process).

### Decision
**DuckDB** for Gold layer queries in the API.

### Rationale
- Gold layer is pre-aggregated: typical query scans < 1GB of Parquet
- DuckDB reads Parquet from S3 directly via httpfs — zero data movement
- DuckDB query latency: 50-300ms. Spark initialization alone: 15-30 seconds
- DuckDB runs in-process with the FastAPI app — no separate infrastructure
- Benchmark: DuckDB scans 100M rows/sec from Parquet; PostgreSQL would need ETL first

### When we'd change this decision
If Gold layer tables grew beyond 500GB or required concurrent write access,
we'd add ClickHouse or Redshift as a serving layer.

---

## ADR-003: Airflow over Prefect/Dagster for Orchestration

**Date**: 2024-01-10
**Status**: Accepted

### Context
We need a workflow orchestrator for batch pipelines.
Candidates: Apache Airflow, Prefect, Dagster, dbt Cloud

### Decision
**Apache Airflow 2.8** with LocalExecutor (development) / CeleryExecutor (production).

### Rationale
- Market dominance: >60% of data engineering job postings require Airflow knowledge
- Interview signal: Hiring managers at MTN, Moniepoint recognize Airflow patterns
- Feature maturity: TaskGroups, Dataset-aware scheduling, SLA callbacks
- Self-hostable: Fits the 100% free requirement
- Trade-off accepted: Dagster has better observability; Prefect has better DX.
  For portfolio signal-to-noise ratio, Airflow is the right choice.

### Consequences
- Positive: Recognizable to 90% of interviewers
- Negative: More verbose DAG code than Prefect; harder to test
- Mitigation: Use TaskGroups and proper testing fixtures to offset verbosity

---

## ADR-004: Kafka Partition Strategy

**Date**: 2024-01-12
**Status**: Accepted

### Context
How should we partition Kafka topics for optimal throughput and ordering?

### Decision
- `orders.v1.ghana`: 6 partitions, key=order_id
- `payments.v1.ghana`: 6 partitions, key=payment_id
- `riders.gps.v1.ghana`: 4 partitions, key=rider_id
- `mobile_money.v1.ghana`: 4 partitions, key=transaction_id
- `clickstream.v1.ghana`: 3 partitions, key=session_id (or null for round-robin)
- `weather.v1.ghana`: 3 partitions, key=city

### Rationale
**Why key=order_id for orders?**
All events for one order (placed → confirmed → delivered) go to the same partition.
This preserves ordering within an order's lifecycle. Consumers processing events
for a single order see them in sequence.

**Why 6 partitions for orders/payments?**
Rule of thumb: partitions = (target throughput) / (per-partition throughput).
Orders peak at ~2000/sec. Kafka partition handles ~500/sec. 6 gives headroom.
For production at real scale: 12-24 partitions.

**Why not more partitions?**
More partitions = more file handles, higher metadata overhead, slower consumer
rebalancing. 6 is the right granularity for 100M events/day at our simulated scale.

---

## ADR-005: Medallion Architecture (Bronze/Silver/Gold)

**Date**: 2024-01-08
**Status**: Accepted

### Context
How should the Lakehouse be structured?

### Decision
Three-layer Medallion Architecture:
- **Bronze**: Raw, immutable, append-only. One-to-one with source.
- **Silver**: Cleaned, deduplicated, typed, enriched. Source of truth.
- **Gold**: Business-ready aggregates. Optimized for consumption.

### Rationale
This is the industry-standard pattern at Databricks customers (Uber, Airbnb, etc.).
It provides:
1. **Traceability**: Can always trace Gold back to Bronze
2. **Reprocessability**: Bronze is the "source of truth" — reprocess Silver from it anytime
3. **Isolation**: Breaking change in a source only affects Bronze; Silver is protected
4. **SLA management**: Each layer has its own SLA and quality contract

### Consequences
- Storage cost: Data is stored ~3x (once per layer). Acceptable for the insights gained.
- At scale: Gold and Silver have aggressive retention; Bronze has longest retention.

---

## ADR-006: SCD Type 2 via dbt Snapshots

**Date**: 2024-02-01
**Status**: Accepted

### Context
How do we track slowly changing dimensions (customer segments, merchant tiers)?

### Decision
**dbt Snapshots** for SCD Type 2 on customer and merchant dimensions.

### Rationale
- dbt snapshot strategy='check' handles the upsert logic
- Generates standard dbt_valid_from / dbt_valid_to columns
- Integrates naturally into the dbt DAG (runs after staging, before marts)
- Enables time-travel queries: "What segment was this customer in 6 months ago?"

### Alternative considered
**Delta Lake MERGE with history table** — more flexible but requires custom Spark code
and loses the declarative simplicity of dbt. For ML training data that needs historical
labels, we'd add a Delta table with `retain history` and export snapshots.

---

## ADR-007: Simulated Schema Registry (not Confluent)

**Date**: 2024-01-08
**Status**: Accepted

### Context
Production systems use Confluent Schema Registry or AWS Glue Schema Registry.
Both require paid cloud services.

### Decision
Simulate schema registry behavior using:
1. Pydantic models as the canonical schema definition (producers validate against these)
2. `metadata.schema_registry` PostgreSQL table for version tracking
3. Schema validation in the Kafka producer before each send

### Rationale
This demonstrates understanding of WHY schema registry matters (schema evolution,
compatibility enforcement) without requiring paid infrastructure. In an interview,
you can explain: "In production I'd use Confluent Schema Registry with BACKWARD
compatibility mode. Here I simulated the behavior to demonstrate the concept."

---

## ADR-008: Dual-Model Approach for Testing (DuckDB + pytest)

**Date**: 2024-02-10
**Status**: Accepted

### Context
How do we test pipeline logic without a running Spark cluster?

### Decision
- **Unit tests**: DuckDB in-process to test SQL logic, pytest for Python logic
- **Integration tests**: Full Docker Compose stack in CI (main/develop branches only)
- **Data tests**: dbt tests on every PR

### Rationale
DuckDB is SQL-compatible enough to validate transformation logic without Spark.
This keeps the unit test suite under 60 seconds (vs 10+ minutes with Spark).
The CI/CD strategy reflects production practice:
- Fast tests on every commit (unit + dbt compile)
- Slow tests on merge (integration)

This is the "test pyramid" applied to data engineering.
