{{
  config(
    materialized='incremental',
    unique_key='order_id',
    incremental_strategy='delete+insert',
    partition_by={
      "field": "order_date",
      "data_type": "date",
      "granularity": "day"
    },
    cluster_by=["city", "order_status"],
    on_schema_change='sync_all_columns',
    tags=['staging', 'orders', 'daily']
  )
}}

/*
  Staging model: stg_orders
  ==========================
  Purpose: Clean, type-cast, and standardize raw Bronze order data.

  This is the FIRST transformation layer. The contract here:
  - Remove structural duplicates (same event_id appearing twice from Kafka)
  - Cast all fields to correct types
  - Standardize nulls (use empty string vs NULL consistently)
  - Add derived convenience columns
  - DO NOT apply business logic — that belongs in intermediate models

  Why incremental + merge?
  - Orders arrive continuously; we don't reprocess all history daily
  - MERGE handles both new orders AND status updates to existing orders
  - unique_key=order_id ensures we keep the latest status per order

  Interview point: The incremental strategy choice matters.
  - `append`: Fast but creates duplicates if you re-run
  - `merge`: Correct for mutable records like order status
  - `insert_overwrite` (partitions): Best for immutable append-only data
  - We use merge here because order_status changes over time
*/

WITH

-- ============================================================
-- Step 1: Read from Bronze layer
-- ============================================================
raw_orders AS (
  SELECT * FROM {{ source('bronze', 'orders') }}
  {% if is_incremental() %}
    -- Only process new/modified records since last run
    -- We use ingestion_timestamp (not event_timestamp) to catch late arrivals
    WHERE ingestion_timestamp > (
      SELECT COALESCE(MAX(ingestion_timestamp), '2020-01-01')
      FROM {{ this }}
    )
  {% endif %}
),

-- ============================================================
-- Step 2: Deduplicate (handle Kafka at-least-once delivery)
-- ============================================================
deduplicated AS (
  SELECT *,
    ROW_NUMBER() OVER (
      PARTITION BY event_id
      ORDER BY ingestion_timestamp DESC  -- Keep latest ingestion of same event
    ) AS row_num
  FROM raw_orders
),

dedup_orders AS (
  SELECT * FROM deduplicated
  WHERE row_num = 1
),

-- ============================================================
-- Step 3: Type casting and standardization
-- ============================================================
typed_orders AS (
  SELECT
    -- Identity
    event_id,
    order_id,
    customer_id,
    merchant_id,
    COALESCE(CAST(rider_id AS VARCHAR), 'UNASSIGNED') AS rider_id,

    -- Status
    UPPER(TRIM(order_status)) AS order_status,

    -- Geography
    city,
    region_code,
    ROUND(CAST(pickup_location.latitude AS NUMERIC), 6) AS pickup_lat,
    ROUND(CAST(pickup_location.longitude AS NUMERIC), 6) AS pickup_lon,
    ROUND(CAST(delivery_location.latitude AS NUMERIC), 6) AS delivery_lat,
    ROUND(CAST(delivery_location.longitude AS NUMERIC), 6) AS delivery_lon,

    -- Financial — always store in GHS with 2 decimal places
    ROUND(CAST(subtotal_ghs AS NUMERIC), 2) AS subtotal_ghs,
    ROUND(CAST(delivery_fee_ghs AS NUMERIC), 2) AS delivery_fee_ghs,
    ROUND(CAST(discount_ghs AS NUMERIC), 2) AS discount_ghs,
    ROUND(CAST(total_amount_ghs AS NUMERIC), 2) AS total_amount_ghs,
    NULLIF(TRIM(promo_code), '') AS promo_code,

    -- Counts
    CAST(item_count AS INTEGER) AS item_count,

    -- Timing
    CAST(event_timestamp AS TIMESTAMP) AS event_timestamp,
    CAST(placed_at AS TIMESTAMP) AS placed_at,
    CAST(confirmed_at AS TIMESTAMP) AS confirmed_at,
    CAST(picked_up_at AS TIMESTAMP) AS picked_up_at,
    CAST(delivered_at AS TIMESTAMP) AS delivered_at,

    -- Delivery performance
    CAST(estimated_delivery_minutes AS INTEGER) AS estimated_delivery_minutes,
    CAST(actual_delivery_minutes AS INTEGER) AS actual_delivery_minutes,

    -- Context flags
    CAST(is_first_order AS BOOLEAN) AS is_first_order,
    COALESCE(CAST(weather_condition AS VARCHAR), 'none') AS weather_condition,
    COALESCE(platform, 'unknown') AS platform,
    COALESCE(source_system, 'unknown') AS source_system,
    schema_version,

    -- Ingestion metadata
    CAST(ingestion_timestamp AS TIMESTAMP) AS ingestion_timestamp,
    CAST(partition_date AS DATE) AS partition_date

  FROM dedup_orders
  WHERE
    -- Hard filter: reject clearly invalid records
    order_id IS NOT NULL
    AND customer_id IS NOT NULL
    AND merchant_id IS NOT NULL
    AND event_timestamp IS NOT NULL
    AND CAST(total_amount_ghs AS NUMERIC) >= 0  -- Negative totals are invalid (refunds handled separately)
),

-- ============================================================
-- Step 4: Add derived columns
-- ============================================================
enriched_orders AS (
  SELECT
    *,
    -- Date dimensions for easy partitioning and aggregation
    CAST(event_timestamp AS DATE) AS order_date,
    DATE_TRUNC('week', CAST(event_timestamp AS DATE)) AS order_week,
    DATE_TRUNC('month', CAST(event_timestamp AS DATE)) AS order_month,
    EXTRACT(HOUR FROM event_timestamp) AS order_hour,
    EXTRACT(DOW FROM event_timestamp) AS order_day_of_week,  -- 0=Sunday

    -- Delivery performance flags
    CASE
      WHEN order_status = 'DELIVERED' AND actual_delivery_minutes IS NOT NULL
        AND actual_delivery_minutes <= estimated_delivery_minutes THEN TRUE
      WHEN order_status = 'DELIVERED' THEN FALSE
      ELSE NULL
    END AS was_on_time,

    CASE
      WHEN order_status = 'DELIVERED' AND actual_delivery_minutes IS NOT NULL
        THEN actual_delivery_minutes - estimated_delivery_minutes
      ELSE NULL
    END AS delivery_time_variance_minutes,

    -- Order completion flag
    CASE order_status
      WHEN 'DELIVERED' THEN TRUE
      WHEN 'CANCELLED' THEN FALSE
      WHEN 'REFUNDED' THEN FALSE
      ELSE NULL  -- In-progress
    END AS is_completed,

    -- Revenue flag
    CASE order_status
      WHEN 'DELIVERED' THEN TRUE
      ELSE FALSE
    END AS is_revenue_generating,

    -- Late arrival flag (for data quality tracking)
    CASE
      WHEN ingestion_timestamp > event_timestamp + INTERVAL '30 minutes' THEN TRUE
      ELSE FALSE
    END AS is_late_arrival,

    -- Time to confirm (operational KPI)
    CASE
      WHEN confirmed_at IS NOT NULL AND placed_at IS NOT NULL
        THEN EXTRACT(EPOCH FROM (confirmed_at - placed_at)) / 60
      ELSE NULL
    END AS time_to_confirm_minutes

  FROM typed_orders
)

SELECT * FROM enriched_orders
