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
    tags=['intermediate', 'orders', 'daily']
  )
}}

/*
  Intermediate model: int_orders_enriched
  =========================================
  Purpose: Join order facts with dimension context needed for analytics.

  Layer contract:
  - Staging handles cleaning. Intermediate handles JOINING and ENRICHING.
  - No aggregations here — those belong in marts.
  - This model is the "wide fact" that marts query from.

  What we add at this layer:
  1. Customer segment and LTV bucket
  2. Merchant category and performance tier
  3. Regional context (is it a growing region?)
  4. Promotion attribution
  5. Weather context joined from weather events
  6. Calculated revenue metrics (net revenue after fees)

  Interview point: Why not do all joins in the mart?
  - Marts should be fast and simple. If the mart has 8 joins, it's slow.
  - Intermediate models are the dbt equivalent of "pre-aggregated views"
    that all downstream marts share. DRY principle applied to SQL.
*/

WITH

orders AS (
  SELECT * FROM {{ ref('stg_orders') }}
  {% if is_incremental() %}
    WHERE order_date > (SELECT MAX(order_date) FROM {{ this }}) - INTERVAL '3 days'
    -- Look back 3 days to catch late-arriving status updates
  {% endif %}
),

-- LTV and merchant revenue are DERIVED facts from actual order history, not
-- static dimension attributes — the dimension snapshot (stg_customers /
-- stg_merchants) only carries slowly-changing profile data (segment,
-- category, registration date). Computed here from the full order history,
-- independent of this model's own incremental `orders` CTE above.
customer_ltv AS (
  SELECT
    customer_id,
    SUM(total_amount_ghs) AS total_lifetime_value_ghs
  FROM {{ ref('stg_orders') }}
  WHERE is_revenue_generating
  GROUP BY customer_id
),

merchant_revenue AS (
  SELECT
    merchant_id,
    SUM(total_amount_ghs)
      / GREATEST(DATE_DIFF('month', MIN(order_date), MAX(order_date)) + 1, 1)
      AS avg_monthly_revenue_ghs
  FROM {{ ref('stg_orders') }}
  WHERE is_revenue_generating
  GROUP BY merchant_id
),

customers AS (
  SELECT
    sc.customer_id,
    sc.city AS customer_city,
    sc.region_code AS customer_region,
    sc.customer_segment,
    sc.registered_at AS customer_registered_at,
    CASE
      WHEN COALESCE(cl.total_lifetime_value_ghs, 0) >= 5000 THEN 'platinum'
      WHEN COALESCE(cl.total_lifetime_value_ghs, 0) >= 1000 THEN 'gold'
      WHEN COALESCE(cl.total_lifetime_value_ghs, 0) >= 200  THEN 'silver'
      ELSE 'bronze'
    END AS customer_ltv_bucket
  FROM {{ ref('stg_customers') }} sc
  LEFT JOIN customer_ltv cl USING (customer_id)
),

merchants AS (
  SELECT
    sm.merchant_id,
    sm.merchant_name,
    sm.merchant_category,
    sm.city AS merchant_city,
    sm.region_code AS merchant_region,
    sm.rating AS merchant_rating,
    CASE
      WHEN COALESCE(mr.avg_monthly_revenue_ghs, 0) >= 50000 THEN 'enterprise'
      WHEN COALESCE(mr.avg_monthly_revenue_ghs, 0) >= 10000 THEN 'growth'
      WHEN COALESCE(mr.avg_monthly_revenue_ghs, 0) >= 2000  THEN 'established'
      ELSE 'emerging'
    END AS merchant_tier,
    sm.is_active AS merchant_is_active
  FROM {{ ref('stg_merchants') }} sm
  LEFT JOIN merchant_revenue mr USING (merchant_id)
),

regions AS (
  SELECT
    region_code,
    region_name,
    is_coastal,
    TRUE AS is_active_region
  FROM {{ ref('stg_regions') }}
),

weather AS (
  SELECT DISTINCT ON (city, DATE_TRUNC('hour', event_timestamp))
    city,
    DATE_TRUNC('hour', event_timestamp) AS weather_hour,
    rainfall_intensity,
    temperature_celsius,
    rainfall_mm
  FROM {{ ref('stg_weather') }}
  ORDER BY city, DATE_TRUNC('hour', event_timestamp), event_timestamp DESC
),

-- ============================================================
-- Platform fee calculation
-- ============================================================
order_economics AS (
  SELECT
    o.*,

    CASE m.merchant_tier
      WHEN 'enterprise' THEN 0.12
      WHEN 'growth'     THEN 0.15
      WHEN 'established' THEN 0.18
      ELSE 0.20
    END AS platform_commission_rate,

    CASE m.merchant_tier
      WHEN 'enterprise' THEN o.total_amount_ghs * 0.12
      WHEN 'growth'     THEN o.total_amount_ghs * 0.15
      WHEN 'established' THEN o.total_amount_ghs * 0.18
      ELSE o.total_amount_ghs * 0.20
    END AS platform_revenue_ghs,

    COALESCE(5.0 + (o.estimated_delivery_minutes * 1.0), 5.0) AS rider_payout_ghs,

    CASE
      WHEN o.promo_code IS NOT NULL THEN o.discount_ghs
      ELSE 0
    END AS promo_cost_ghs

  FROM orders o
  LEFT JOIN merchants m USING (merchant_id)
),

-- ============================================================
-- Final enriched fact
-- ============================================================
enriched AS (
  SELECT
    -- Core order fields
    oe.event_id,
    oe.order_id,
    oe.customer_id,
    oe.merchant_id,
    oe.rider_id,
    oe.order_status,

    -- Geography
    oe.city,
    oe.region_code,
    r.region_name,
    r.is_coastal,

    -- Customer context
    c.customer_segment,
    c.customer_ltv_bucket,
    c.customer_registered_at,
    DATE_PART('day', oe.event_timestamp - c.customer_registered_at) AS customer_age_days,

    -- Merchant context
    m.merchant_name,
    m.merchant_category,
    m.merchant_tier,
    m.merchant_rating,

    -- Financial
    oe.subtotal_ghs,
    oe.delivery_fee_ghs,
    oe.discount_ghs,
    oe.total_amount_ghs,
    oe.item_count,
    oe.platform_commission_rate,
    oe.platform_revenue_ghs,
    oe.rider_payout_ghs,
    oe.promo_cost_ghs,

    oe.platform_revenue_ghs - oe.rider_payout_ghs - oe.promo_cost_ghs AS net_margin_ghs,

    -- Promo
    oe.promo_code,
    oe.is_first_order,

    -- Timing
    oe.order_date,
    oe.order_week,
    oe.order_month,
    oe.order_hour,
    oe.order_day_of_week,
    oe.placed_at,
    oe.confirmed_at,
    oe.picked_up_at,
    oe.delivered_at,
    oe.estimated_delivery_minutes,
    oe.actual_delivery_minutes,
    oe.delivery_time_variance_minutes,

    -- Performance flags
    oe.is_completed,
    oe.is_revenue_generating,
    oe.was_on_time,
    oe.is_late_arrival,
    oe.time_to_confirm_minutes,

    -- Weather context
    w.rainfall_intensity AS weather_at_order_time,
    w.temperature_celsius,
    w.rainfall_mm,

    -- Platform
    oe.platform,
    oe.source_system,
    oe.schema_version,
    oe.ingestion_timestamp,
    oe.event_timestamp

  FROM order_economics oe
  LEFT JOIN customers c USING (customer_id)
  LEFT JOIN merchants m USING (merchant_id)
  LEFT JOIN regions r ON oe.region_code = r.region_code
  LEFT JOIN weather w
    ON oe.city = w.city
    AND DATE_TRUNC('hour', oe.event_timestamp) = w.weather_hour
)

SELECT * FROM enriched