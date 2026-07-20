-- stg_mobile_money.sql
-- Staging for mobile money (MoMo) transactions: MTN, Vodafone, AirtelTigo.
--
-- NOTE: rewritten to match the actual MobileMoneyEvent schema
-- (data_generator/core/schemas.py) — the original version referenced
-- customer_id/region/reference_order_id/processing_time_ms, none of which
-- exist. The real event's customer proxy is sender_id, location is
-- sender_city/receiver_city (no region field at all), and there's no link
-- back to an order_id.

{{
  config(
    materialized='incremental',
    unique_key='transaction_id',
    incremental_strategy='delete+insert',
    on_schema_change='sync_all_columns',
    tags=['staging', 'mobile_money', 'daily']
  )
}}

WITH raw AS (
    SELECT * FROM {{ source('bronze', 'mobile_money') }}
    {% if is_incremental() %}
   WHERE CAST(ingestion_timestamp AS TIMESTAMP) > (SELECT MAX(ingestion_timestamp) FROM {{ this }})
    {% endif %}
),

deduplicated AS (
    SELECT *,
        ROW_NUMBER() OVER (PARTITION BY transaction_id ORDER BY ingestion_timestamp DESC) AS row_num
    FROM raw
),

cleaned AS (
    SELECT
        transaction_id,
        sender_id                                         AS customer_id,
        receiver_id,
        UPPER(TRIM(provider))                             AS momo_provider,   -- MTN_MOMO | TELECEL_CASH | AIRTELTIGO | ZEEPAY | CARD | CASH | OTHER_MOMO
        LOWER(TRIM(transaction_type))                     AS transaction_type, -- p2p | bill_payment | airtime | food_payment | cash_out | cash_in
        CAST(amount_ghs AS NUMERIC(12,2))                 AS amount_ghs,
        CAST(fee_ghs AS NUMERIC(12,2))                    AS fee_ghs,
        CAST(amount_ghs AS NUMERIC(12,2)) - COALESCE(CAST(fee_ghs AS NUMERIC(12,2)), 0) AS net_amount_ghs,
        LOWER(TRIM(status))                               AS status,
        CASE WHEN LOWER(status) = 'success' THEN TRUE ELSE FALSE END AS is_successful,
        CAST(event_timestamp AS TIMESTAMP)                AS event_timestamp,
        CAST(ingestion_timestamp AS TIMESTAMP)            AS ingestion_timestamp,
        DATE_TRUNC('day', event_timestamp)                AS transaction_date,
        LOWER(TRIM(sender_city))                          AS city,
        LOWER(TRIM(receiver_city))                        AS receiver_city,
        COALESCE(is_cross_network, FALSE)                 AS is_cross_network
    FROM deduplicated
    WHERE row_num = 1
      AND transaction_id IS NOT NULL
      AND CAST(amount_ghs AS NUMERIC(12,2)) > 0
)

SELECT * FROM cleaned
