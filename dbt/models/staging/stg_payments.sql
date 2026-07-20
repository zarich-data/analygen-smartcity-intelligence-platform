-- stg_payments.sql
-- Cleans and type-casts raw payment events from Bronze.
-- One row per payment event; deduplication on payment_id + event_timestamp.
--
-- NOTE: rewritten to match the actual PaymentEvent schema
-- (data_generator/core/schemas.py) — the original version referenced a
-- payment_method / platform_fee_ghs / region / processing_time_ms / is_mobile
-- that don't exist. The real event has fee_ghs, region_code, and
-- fraud-signal fields (is_suspected_fraud, fraud_score) instead.

{{
  config(
    materialized='incremental',
    unique_key='payment_event_id',
    on_schema_change='sync_all_columns',
    tags=['staging', 'payments', 'daily']
  )
}}

WITH raw AS (
    SELECT * FROM {{ source('bronze', 'payments') }}
    {% if is_incremental() %}
    WHERE ingestion_timestamp > (SELECT MAX(ingestion_timestamp) FROM {{ this }})
    {% endif %}
),

deduped AS (
    SELECT *,
           ROW_NUMBER() OVER (PARTITION BY payment_id ORDER BY event_timestamp DESC) AS rn
    FROM raw
),

cleaned AS (
    SELECT
        payment_id                                        AS payment_event_id,
        CAST(order_id AS VARCHAR)                         AS order_id,
        CAST(customer_id AS VARCHAR)                      AS customer_id,
        CAST(merchant_id AS VARCHAR)                      AS merchant_id,

        -- Normalise provider name
        UPPER(TRIM(payment_provider))                     AS payment_provider,

        -- Amounts
        CAST(amount_ghs AS NUMERIC(12,2))                 AS amount_ghs,
        CAST(fee_ghs AS NUMERIC(12,2))                    AS fee_ghs,
        CAST(amount_ghs AS NUMERIC(12,2)) - COALESCE(CAST(fee_ghs AS NUMERIC(12,2)), 0) AS merchant_payout_ghs,

        -- Status
        LOWER(TRIM(payment_status))                       AS payment_status,
        CASE WHEN LOWER(payment_status) = 'success' THEN TRUE ELSE FALSE END AS is_successful,

        -- Timestamps
        CAST(event_timestamp AS TIMESTAMP)                AS event_timestamp,
        CAST(ingestion_timestamp AS TIMESTAMP)            AS ingestion_timestamp,
        DATE_TRUNC('day', event_timestamp)                AS payment_date,

        -- Location
        LOWER(TRIM(city))                                 AS city,
        region_code,

        -- Fraud signals
        COALESCE(is_suspected_fraud, FALSE)               AS is_suspected_fraud,
        fraud_score

    FROM deduped
    WHERE rn = 1
      AND payment_id IS NOT NULL
      AND CAST(amount_ghs AS NUMERIC(12,2)) > 0
      AND event_timestamp IS NOT NULL
)

SELECT * FROM cleaned
