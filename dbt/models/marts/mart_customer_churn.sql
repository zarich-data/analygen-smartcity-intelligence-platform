-- mart_customer_churn.sql
-- Gold layer: one row per customer with RFM features + churn risk score.
-- This table is the primary input to the ML churn model.

{{
  config(
    materialized='table',
    tags=['mart', 'churn', 'ml_input', 'daily']
  )
}}

WITH orders_rfm AS (
    SELECT
        so.customer_id,
        MAX(so.event_timestamp)                           AS last_order_ts,
        MIN(so.event_timestamp)                           AS first_order_ts,
        COUNT(DISTINCT so.order_id)                       AS lifetime_orders,
        COUNT(DISTINCT CASE
            WHEN so.event_timestamp >= NOW() - INTERVAL '90 days'
            THEN so.order_id END)                         AS orders_90d,
        COUNT(DISTINCT CASE
            WHEN so.event_timestamp >= NOW() - INTERVAL '30 days'
            THEN so.order_id END)                         AS orders_30d,
        SUM(so.total_amount_ghs)                          AS lifetime_gmv_ghs,
        SUM(CASE WHEN so.event_timestamp >= NOW() - INTERVAL '90 days'
                 THEN so.total_amount_ghs ELSE 0 END)      AS gmv_90d_ghs,
        AVG(so.total_amount_ghs)                          AS avg_order_value_ghs,
        -- category doesn't exist on the order event itself — it's a
        -- merchant attribute, so joined in from stg_merchants here.
        COUNT(DISTINCT sm.merchant_category)               AS category_diversity,
        COUNT(DISTINCT so.city)                           AS city_diversity,
        MAX(so.order_status = 'CANCELLED')::INT           AS had_cancellation
    FROM {{ ref('stg_orders') }} so
    LEFT JOIN {{ ref('stg_merchants') }} sm USING (merchant_id)
    GROUP BY so.customer_id
),

payments_rfm AS (
    SELECT
        customer_id,
        COUNT(DISTINCT payment_event_id)                  AS lifetime_payments,
        COUNT(DISTINCT payment_provider)                  AS payment_providers_used,
        -- processing_time_ms doesn't exist on the real PaymentEvent — use
        -- the fraud_score signal we do have instead as a payment-health proxy.
        AVG(fraud_score)                                  AS avg_fraud_score,
        SUM(CASE WHEN NOT is_successful THEN 1 ELSE 0 END) AS failed_payment_count
    FROM {{ ref('stg_payments') }}
    GROUP BY customer_id
),

funnel_summary AS (
    SELECT
        customer_id,
        SUM(total_sessions)                               AS lifetime_sessions,
        MAX(funnel_stage_reached)                         AS best_funnel_stage,
        COUNT(DISTINCT funnel_date)                       AS active_days_app
    FROM {{ ref('int_customer_funnel') }}
    GROUP BY customer_id
),

churn_features AS (
    SELECT
        o.customer_id,

        -- Recency
        EXTRACT(DAY FROM NOW() - o.last_order_ts)::INT    AS days_since_last_order,
        EXTRACT(DAY FROM NOW() - o.first_order_ts)::INT   AS customer_age_days,

        -- Frequency
        o.lifetime_orders,
        o.orders_90d,
        o.orders_30d,
        CASE WHEN customer_age_days > 0
             THEN ROUND(o.lifetime_orders::NUMERIC / NULLIF(customer_age_days,0) * 30, 4)
        END                                               AS orders_per_30d_rate,

        -- Monetary
        ROUND(o.lifetime_gmv_ghs::NUMERIC, 2)             AS lifetime_gmv_ghs,
        ROUND(o.gmv_90d_ghs::NUMERIC, 2)                  AS gmv_90d_ghs,
        ROUND(o.avg_order_value_ghs::NUMERIC, 2)          AS avg_order_value_ghs,

        -- Product breadth
        o.category_diversity,
        o.city_diversity,
        o.had_cancellation,

        -- Payment health
        COALESCE(p.lifetime_payments, 0)                  AS lifetime_payments,
        COALESCE(p.payment_providers_used, 1)             AS payment_providers_used,
        COALESCE(p.failed_payment_count, 0)               AS failed_payment_count,
        ROUND(COALESCE(p.avg_fraud_score, 0)::NUMERIC, 4) AS avg_fraud_score,

        -- App engagement
        COALESCE(f.lifetime_sessions, 0)                  AS lifetime_app_sessions,
        COALESCE(f.active_days_app, 0)                    AS active_days_app,

        -- Churn label (ground truth for training: churned if no order in 60 days)
        CASE WHEN EXTRACT(DAY FROM NOW() - o.last_order_ts) > 60
             THEN TRUE ELSE FALSE END                     AS is_churned_label,

        -- Risk tier (heuristic — overridden by ML in production)
        CASE
            WHEN EXTRACT(DAY FROM NOW() - o.last_order_ts) > 60  THEN 'critical'
            WHEN EXTRACT(DAY FROM NOW() - o.last_order_ts) > 30  THEN 'high'
            WHEN EXTRACT(DAY FROM NOW() - o.last_order_ts) > 14  THEN 'medium'
            ELSE 'low'
        END                                               AS heuristic_churn_risk,

        NOW()                                             AS computed_at

    FROM orders_rfm o
    LEFT JOIN payments_rfm p ON o.customer_id = p.customer_id
    LEFT JOIN funnel_summary f ON o.customer_id = f.customer_id
)

SELECT * FROM churn_features
