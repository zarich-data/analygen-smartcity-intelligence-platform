-- mart_fraud_signals.sql
-- Gold layer: daily aggregated fraud signals per customer and merchant.
-- Feeds real-time fraud scoring API + fraud analyst dashboard.

{{
  config(
    materialized='incremental',
    unique_key=['entity_id', 'entity_type', 'signal_date'],
    on_schema_change='sync_all_columns',
    tags=['mart', 'fraud', 'daily']
  )
}}

WITH payment_velocity AS (
    -- Per-customer: transaction velocity and amount patterns
    SELECT
        customer_id                                       AS entity_id,
        'customer'                                        AS entity_type,
        DATE(event_timestamp)                             AS signal_date,

        COUNT(*)                                          AS tx_count_day,
        SUM(amount_ghs)                                   AS total_amount_day_ghs,
        AVG(amount_ghs)                                   AS avg_amount_ghs,
        MAX(amount_ghs)                                   AS max_single_tx_ghs,
        MIN(amount_ghs)                                   AS min_single_tx_ghs,
        COUNT(DISTINCT payment_provider)                  AS providers_used,
        COUNT(CASE WHEN NOT is_successful THEN 1 END)     AS failed_tx_count,
        COUNT(CASE WHEN amount_ghs < 2 THEN 1 END)        AS micro_tx_count,  -- card testing signal
        COUNT(CASE WHEN amount_ghs > 1000 THEN 1 END)     AS high_value_tx_count

    FROM {{ ref('stg_payments') }}
    {% if is_incremental() %}
    WHERE event_timestamp >= (SELECT MAX(signal_date) - INTERVAL '3 days' FROM {{ this }})
    {% endif %}
    GROUP BY customer_id, DATE(event_timestamp)
),

merchant_velocity AS (
    -- Per-merchant: unusual payout patterns
    SELECT
        merchant_id                                       AS entity_id,
        'merchant'                                        AS entity_type,
        DATE(event_timestamp)                             AS signal_date,
        COUNT(*)                                          AS tx_count_day,
        SUM(amount_ghs)                                   AS total_amount_day_ghs,
        AVG(amount_ghs)                                   AS avg_amount_ghs,
        MAX(amount_ghs)                                   AS max_single_tx_ghs,
        MIN(amount_ghs)                                   AS min_single_tx_ghs,
        COUNT(DISTINCT payment_provider)                  AS providers_used,
        COUNT(CASE WHEN NOT is_successful THEN 1 END)     AS failed_tx_count,
        0                                                 AS micro_tx_count,
        COUNT(CASE WHEN amount_ghs > 2000 THEN 1 END)     AS high_value_tx_count
    FROM {{ ref('stg_payments') }}
    {% if is_incremental() %}
    WHERE event_timestamp >= (SELECT MAX(signal_date) - INTERVAL '3 days' FROM {{ this }})
    {% endif %}
    GROUP BY merchant_id, DATE(event_timestamp)
),

all_signals AS (
    SELECT * FROM payment_velocity
    UNION ALL
    SELECT * FROM merchant_velocity
),

scored AS (
    SELECT
        *,
        -- Composite fraud signal score (0–100)
        LEAST(100, (
            CASE WHEN tx_count_day > 20         THEN 25 ELSE 0 END +
            CASE WHEN total_amount_day_ghs > 5000 THEN 20 ELSE 0 END +
            CASE WHEN micro_tx_count > 2         THEN 20 ELSE 0 END +
            CASE WHEN failed_tx_count > 3        THEN 15 ELSE 0 END +
            CASE WHEN high_value_tx_count > 2    THEN 10 ELSE 0 END +
            CASE WHEN providers_used > 3          THEN 10 ELSE 0 END
        ))                                                AS fraud_signal_score,

        NOW()                                             AS computed_at
    FROM all_signals
)

SELECT
    *,
    CASE
        WHEN fraud_signal_score >= 70 THEN 'critical'
        WHEN fraud_signal_score >= 40 THEN 'elevated'
        WHEN fraud_signal_score >= 20 THEN 'watch'
        ELSE 'normal'
    END                                                   AS risk_tier
FROM scored
