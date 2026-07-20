{{
  config(
    materialized='table',
    tags=['staging', 'merchants']
  )
}}

/*
  Staging model: stg_merchants
  ==============================
  Purpose: Clean, type-cast merchant dimension snapshot from Bronze.

  Source: data_generator/publish_dimensions.py publishes the generator's
  in-memory merchant entity pool directly to bronze/merchants/ as a
  full-snapshot batch load, same pattern as stg_customers.

  NOTE: avg_monthly_revenue_ghs is intentionally NOT sourced here — it's
  computed downstream in int_orders_enriched.sql from actual order history,
  since it's a derived fact, not a static dimension attribute.
*/

WITH raw_merchants AS (
  SELECT * FROM {{ source('bronze', 'merchants') }}
),

deduplicated AS (
  SELECT *,
    ROW_NUMBER() OVER (
      PARTITION BY merchant_id
      ORDER BY ingestion_timestamp DESC
    ) AS row_num
  FROM raw_merchants
)

SELECT
  merchant_id,
  name AS merchant_name,
  category AS merchant_category,
  city,
  region_code,
  ROUND(CAST(rating AS NUMERIC), 1) AS rating,
  CAST(is_active AS BOOLEAN) AS is_active,
  CAST(opened_at AS TIMESTAMP) AS opened_at,
  CAST(ingestion_timestamp AS TIMESTAMP) AS ingestion_timestamp
FROM deduplicated
WHERE row_num = 1
  AND merchant_id IS NOT NULL