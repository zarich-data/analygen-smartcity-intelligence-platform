{{
  config(
    materialized='table',
    tags=['staging', 'customers']
  )
}}

/*
  Staging model: stg_customers
  ==============================
  Purpose: Clean, type-cast customer dimension snapshot from Bronze.

  Source: data_generator/publish_dimensions.py publishes the generator's
  in-memory customer entity pool directly to bronze/customers/ as a
  full-snapshot batch load (not a Kafka stream — see meta description on
  the `customers` source in schema.yml for why).

  NOTE: total_lifetime_value_ghs is intentionally NOT sourced here — it's
  computed downstream in int_orders_enriched.sql from actual order history,
  since LTV is a derived fact, not a static dimension attribute.
*/

WITH raw_customers AS (
  SELECT * FROM {{ source('bronze', 'customers') }}
),

deduplicated AS (
  SELECT *,
    ROW_NUMBER() OVER (
      PARTITION BY customer_id
      ORDER BY ingestion_timestamp DESC
    ) AS row_num
  FROM raw_customers
)

SELECT
  customer_id,
  name AS customer_name,
  city,
  region_code,
  CASE
    WHEN LOWER(TRIM(segment)) IN ('vip','loyal','occasional','at_risk','churned','new')
    THEN LOWER(TRIM(segment))
    ELSE 'new'
  END AS customer_segment,
  CAST(registered_at AS TIMESTAMP) AS registered_at,
  CAST(is_active AS BOOLEAN) AS is_active,
  CAST(ingestion_timestamp AS TIMESTAMP) AS ingestion_timestamp
FROM deduplicated
WHERE row_num = 1
  AND customer_id IS NOT NULL