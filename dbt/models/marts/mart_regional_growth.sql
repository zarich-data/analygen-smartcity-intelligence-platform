-- mart_regional_growth.sql
-- Gold layer: weekly regional growth metrics.
-- Feeds the "City Intelligence" section of the exec dashboard.
--
-- NOTE: switched source from stg_orders to int_orders_enriched — the
-- original version read stg_orders directly and referenced `region` (real
-- column is region_code) and `platform_fee_ghs` (doesn't exist at the
-- staging layer at all; platform revenue is a computed value that only
-- exists in int_orders_enriched, per that model's own documented
-- layer contract: staging cleans, intermediate joins/computes, marts
-- aggregate). Reading from int_orders_enriched also gets region_name and
-- is_coastal for free, since that join already happened upstream.

{{
  config(
    materialized='incremental',
    unique_key=['region_code', 'city', 'week_start'],
    on_schema_change='sync_all_columns',
    tags=['mart', 'regional', 'weekly']
  )
}}

WITH weekly_orders AS (
    SELECT
        region_code,
        region_name,
        city,
        DATE_TRUNC('week', event_timestamp)               AS week_start,

        -- Volume
        COUNT(DISTINCT order_id)                          AS orders,
        COUNT(DISTINCT customer_id)                       AS unique_customers,
        COUNT(DISTINCT merchant_id)                       AS active_merchants,
        COUNT(DISTINCT rider_id)                          AS active_riders,

        -- Revenue
        SUM(total_amount_ghs)                             AS gmv_ghs,
        SUM(platform_revenue_ghs)                         AS revenue_ghs,
        AVG(total_amount_ghs)                             AS avg_order_value_ghs,

        -- Quality
        COUNT(DISTINCT CASE WHEN order_status = 'DELIVERED'  THEN order_id END) AS completed_orders,
        COUNT(DISTINCT CASE WHEN order_status = 'CANCELLED'  THEN order_id END) AS cancelled_orders,
        AVG(CASE WHEN order_status = 'DELIVERED' THEN actual_delivery_minutes END) AS avg_delivery_min,

        -- New vs returning
        COUNT(DISTINCT CASE WHEN is_first_order THEN customer_id END) AS new_customers

    FROM {{ ref('int_orders_enriched') }}
    {% if is_incremental() %}
    WHERE event_timestamp >= (SELECT MAX(week_start) - INTERVAL '14 days' FROM {{ this }})
    {% endif %}
    GROUP BY region_code, region_name, city, DATE_TRUNC('week', event_timestamp)
),

weather_weekly AS (
    SELECT
        region_code,
        city,
        DATE_TRUNC('week', observation_hour)              AS week_start,
        AVG(temperature_celsius)                          AS avg_temp_c,
        SUM(rainfall_mm)                                  AS total_rainfall_mm,
        COUNT(CASE WHEN is_raining THEN 1 END)            AS rainy_hours
    FROM {{ ref('stg_weather') }}
    GROUP BY region_code, city, DATE_TRUNC('week', observation_hour)
),

with_growth AS (
    SELECT
        o.*,
        w.avg_temp_c,
        w.total_rainfall_mm,
        w.rainy_hours,

        -- Completion rate
        ROUND(o.completed_orders::NUMERIC / NULLIF(o.orders, 0) * 100, 2) AS completion_rate_pct,

        -- WoW growth (LAG)
        LAG(o.gmv_ghs, 1) OVER (PARTITION BY o.region_code, o.city ORDER BY o.week_start)    AS gmv_prev_week_ghs,
        LAG(o.orders,   1) OVER (PARTITION BY o.region_code, o.city ORDER BY o.week_start)    AS orders_prev_week,
        LAG(o.unique_customers,1) OVER (PARTITION BY o.region_code, o.city ORDER BY o.week_start) AS customers_prev_week

    FROM weekly_orders o
    LEFT JOIN weather_weekly w ON o.region_code = w.region_code AND o.city = w.city AND o.week_start = w.week_start
)

SELECT
    *,
    CASE WHEN gmv_prev_week_ghs > 0
         THEN ROUND((gmv_ghs - gmv_prev_week_ghs) / gmv_prev_week_ghs * 100, 2)
    END                                                   AS gmv_wow_growth_pct,
    CASE WHEN orders_prev_week > 0
         THEN ROUND((orders - orders_prev_week)::NUMERIC / orders_prev_week * 100, 2)
    END                                                   AS orders_wow_growth_pct,
    CASE WHEN customers_prev_week > 0
         THEN ROUND((unique_customers - customers_prev_week)::NUMERIC / customers_prev_week * 100, 2)
    END                                                   AS customers_wow_growth_pct,
    NOW()                                                 AS computed_at
FROM with_growth