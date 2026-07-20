# Data Flow Reference

## Kafka Topics

| Topic | Schema | Frequency | Partitions |
|-------|--------|-----------|------------|
| `orders.v1.ghana` | `orders.v1.ghana.schema.json` | On order event | 6 |
| `payments.v1.ghana` | `payments.v1.ghana.schema.json` | On payment | 6 |
| `mobile_money.v1.ghana` | `mobile_money.v1.ghana.schema.json` | On transaction | 3 |
| `riders.gps.v1.ghana` | `riders.gps.v1.ghana.schema.json` | 30s interval | 6 |
| `weather.v1.ghana` | `weather.v1.ghana.schema.json` | Hourly | 2 |
| `clickstream.v1.ghana` | `clickstream.v1.ghana.schema.json` | On user event | 6 |

## dbt Model DAG

```
bronze.orders ──────────────────────────────────────────────────────┐
bronze.payments ────────┐                                           │
bronze.mobile_money ─── │──── stg_payments ────────────────────────►│
bronze.riders_gps ──────┼──── stg_mobile_money                      │
bronze.weather ─────────┼──── stg_riders_gps ─── int_rider_perf ───►mart_rider_allocation
bronze.clickstream ─────┘──── stg_weather                           │
                              stg_clickstream ── int_cust_funnel ───►mart_customer_churn
                                                                     │──► mart_regional_growth
stg_orders (existing) ──────────────────────────────────────────────►│──► mart_fraud_signals
                                                                     └──► mart_daily_revenue_summary
```

## Retention Policy

| Layer | Retention | Storage Format | Compression |
|-------|-----------|---------------|-------------|
| Bronze | 7 years | Parquet | Snappy |
| Silver | 3 years | Parquet | Snappy |
| Gold | Rolling 13 months | Parquet | Zstd |
| Kafka | 7 days | — | LZ4 |

## SLAs

| Pipeline | Target | Alert Threshold |
|----------|--------|----------------|
| Kafka → Bronze | < 5 min lag | > 15 min |
| Bronze → Silver (dbt) | Daily by 04:00 WAT | > 06:00 WAT |
| Silver → Gold (dbt) | Daily by 06:00 WAT | > 08:00 WAT |
| API P95 latency | < 200ms | > 500ms |
| /ml/fraud/score P95 | < 50ms | > 100ms |
