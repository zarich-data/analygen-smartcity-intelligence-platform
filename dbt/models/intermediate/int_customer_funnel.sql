-- int_customer_funnel.sql
-- Daily customer funnel: from first app open through to order completion.
-- Powers the conversion funnel in the exec dashboard.
--
-- NOTE: the `sessions` CTE was rewritten to match the actual
-- ClickstreamEvent schema (see stg_clickstream.sql) — the original version
-- referenced event_type/session_duration_s/page_depth/is_bounce/platform,
-- none of which exist in the real event. The real funnel signal is
-- event_name ('app_open') and funnel_stage ('browse'/'cart'/'checkout'),
-- and there's no session-duration or bounce tracking in this generator, so
-- those engagement metrics are dropped rather than fabricated. `os` is used
-- as the platform dimension instead.

{{
  config(
    materialized='incremental',
    unique_key=['customer_id', 'funnel_date'],
    on_schema_change='sync_all_columns',
    tags=['intermediate', 'customers', 'daily']
  )
}}

WITH sessions AS (
    SELECT
        customer_id,
        event_date                                        AS funnel_date,
        COUNT(DISTINCT session_id)                        AS sessions,
        COUNT(DISTINCT CASE WHEN event_name = 'app_open'    THEN session_id END) AS app_opens,
        COUNT(DISTINCT CASE WHEN funnel_stage = 'browse'   THEN session_id END) AS browse_sessions,
        COUNT(DISTINCT CASE WHEN funnel_stage = 'cart'     THEN session_id END) AS cart_sessions,
        COUNT(DISTINCT CASE WHEN funnel_stage = 'checkout' THEN session_id END) AS checkout_sessions,
        os                                                 AS primary_platform,
        COUNT(DISTINCT event_name)                        AS distinct_event_types
    FROM {{ ref('stg_clickstream') }}
    WHERE customer_id IS NOT NULL
    {% if is_incremental() %}
    AND event_date >= (SELECT MAX(funnel_date) - INTERVAL '3 days' FROM {{ this }})
    {% endif %}
    GROUP BY customer_id, event_date, os
),

orders AS (
    SELECT
        customer_id,
        DATE(event_timestamp)                             AS funnel_date,
        COUNT(DISTINCT order_id)                          AS orders_placed,
        COUNT(DISTINCT CASE WHEN order_status='DELIVERED' THEN order_id END) AS orders_completed,
        SUM(total_amount_ghs)                             AS order_gmv_ghs
    FROM {{ ref('stg_orders') }}
    {% if is_incremental() %}
    WHERE DATE(event_timestamp) >= (SELECT MAX(funnel_date) - INTERVAL '3 days' FROM {{ this }})
    {% endif %}
    GROUP BY customer_id, DATE(event_timestamp)
),

combined AS (
    SELECT
        COALESCE(s.customer_id, o.customer_id)            AS customer_id,
        COALESCE(s.funnel_date, o.funnel_date)            AS funnel_date,

        -- Top of funnel
        COALESCE(s.sessions, 0)                           AS total_sessions,
        COALESCE(s.app_opens, 0)                          AS app_opens,

        -- Mid funnel
        COALESCE(s.browse_sessions, 0)                    AS browse_sessions,
        COALESCE(s.cart_sessions, 0)                      AS cart_sessions,
        COALESCE(s.checkout_sessions, 0)                  AS checkout_sessions,

        -- Bottom of funnel
        COALESCE(o.orders_placed, 0)                      AS orders_placed,
        COALESCE(o.orders_completed, 0)                   AS orders_completed,
        COALESCE(o.order_gmv_ghs, 0)                      AS order_gmv_ghs,

        -- Conversion rates
        CASE WHEN COALESCE(s.browse_sessions,0)>0
             THEN ROUND(COALESCE(s.cart_sessions,0)::NUMERIC/s.browse_sessions*100,2)
        END                                               AS browse_to_cart_pct,
        CASE WHEN COALESCE(s.cart_sessions,0)>0
             THEN ROUND(COALESCE(o.orders_placed,0)::NUMERIC/s.cart_sessions*100,2)
        END                                               AS cart_to_order_pct,

        -- Engagement
        COALESCE(s.distinct_event_types, 0)               AS distinct_event_types,
        s.primary_platform,

        -- Intent flag
        CASE
            WHEN COALESCE(o.orders_placed, 0) > 0 THEN 'converted'
            WHEN COALESCE(s.checkout_sessions, 0) > 0 THEN 'abandoned_checkout'
            WHEN COALESCE(s.cart_sessions, 0) > 0 THEN 'abandoned_cart'
            WHEN COALESCE(s.browse_sessions, 0) > 0 THEN 'browsing_only'
            ELSE 'app_open_only'
        END                                               AS funnel_stage_reached

    FROM sessions s
    FULL OUTER JOIN orders o
        ON s.customer_id = o.customer_id AND s.funnel_date = o.funnel_date
)

SELECT * FROM combined