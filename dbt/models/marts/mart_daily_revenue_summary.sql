{{
  config(
    materialized='table',
    tags=['mart', 'finance', 'executive', 'daily'],
    meta={
      'owner': 'analytics-team',
      'description': 'Daily revenue and operational KPIs — source for executive dashboards',
      'sla': 'Available by 6 AM daily',
      'business_criticality': 'high'
    }
  )
}}

/*
  Mart: mart_daily_revenue_summary
  ==================================
  Purpose: Pre-aggregated daily revenue and ops metrics consumed by:
  - Executive KPI Dashboard (Metabase)
  - Finance reporting (daily P&L)
  - Operations health checks
  - Grafana SLA monitoring

  Grain: One row per (order_date, city, merchant_category)

  Why TABLE not INCREMENTAL here?
  This mart is queried by dashboards constantly. A full refresh ensures
  consistency — no partial day showing in the wrong numbers.
  The source (int_orders_enriched) is incremental, so the compute is managed.
  For true scale (>1B rows source), switch to incremental + insert_overwrite by month.

  Interview point: "How do you handle late-arriving data in aggregates?"
  Answer: We have a 3-day lookback in the intermediate model, and we rebuild
  the last 7 days of this mart on each run. That way a payment that arrives
  2 days late gets correctly attributed to its original order date.
*/

WITH

orders AS (
  SELECT *
  FROM {{ ref('int_orders_enriched') }}
  WHERE order_status IN ('DELIVERED', 'CANCELLED', 'REFUNDED')
    -- Only terminal states — in-progress orders skew revenue metrics
),

-- ============================================================
-- Core revenue aggregation
-- ============================================================
daily_revenue AS (
  SELECT
    order_date,
    city,
    region_code,
    region_name,
    merchant_category,

    -- Volume metrics
    COUNT(DISTINCT order_id) AS total_orders,
    COUNT(DISTINCT CASE WHEN order_status = 'DELIVERED' THEN order_id END) AS completed_orders,
    COUNT(DISTINCT CASE WHEN order_status = 'CANCELLED' THEN order_id END) AS cancelled_orders,
    COUNT(DISTINCT customer_id) AS unique_customers,
    COUNT(DISTINCT merchant_id) AS active_merchants,
    COUNT(DISTINCT CASE WHEN rider_id != 'UNASSIGNED' THEN rider_id END) AS active_riders,

    -- Revenue metrics (only from completed orders)
    SUM(CASE WHEN is_revenue_generating THEN total_amount_ghs ELSE 0 END) AS gross_merchandise_value_ghs,
    SUM(CASE WHEN is_revenue_generating THEN platform_revenue_ghs ELSE 0 END) AS gross_platform_revenue_ghs,
    SUM(CASE WHEN is_revenue_generating THEN rider_payout_ghs ELSE 0 END) AS total_rider_payouts_ghs,
    SUM(CASE WHEN is_revenue_generating THEN promo_cost_ghs ELSE 0 END) AS total_promo_cost_ghs,
    SUM(CASE WHEN is_revenue_generating THEN net_margin_ghs ELSE 0 END) AS net_platform_margin_ghs,
    SUM(CASE WHEN is_revenue_generating THEN discount_ghs ELSE 0 END) AS total_discounts_ghs,
    SUM(CASE WHEN is_revenue_generating THEN delivery_fee_ghs ELSE 0 END) AS total_delivery_fees_ghs,

    -- Average metrics
    AVG(CASE WHEN is_revenue_generating THEN total_amount_ghs END) AS avg_order_value_ghs,
    AVG(CASE WHEN is_revenue_generating THEN item_count END) AS avg_items_per_order,
    AVG(CASE WHEN is_revenue_generating THEN delivery_fee_ghs END) AS avg_delivery_fee_ghs,

    -- Delivery performance
    AVG(CASE WHEN was_on_time IS NOT NULL THEN actual_delivery_minutes END) AS avg_actual_delivery_minutes,
    AVG(CASE WHEN was_on_time IS NOT NULL THEN estimated_delivery_minutes END) AS avg_estimated_delivery_minutes,
    AVG(CASE WHEN was_on_time IS NOT NULL THEN delivery_time_variance_minutes END) AS avg_delivery_variance_minutes,
    SUM(CASE WHEN was_on_time = TRUE THEN 1 ELSE 0 END) AS on_time_deliveries,
    SUM(CASE WHEN was_on_time = FALSE THEN 1 ELSE 0 END) AS late_deliveries,

    -- Conversion and funnel
    SUM(CASE WHEN is_first_order THEN 1 ELSE 0 END) AS new_customer_orders,

    -- Promotion effectiveness
    COUNT(DISTINCT CASE WHEN promo_code IS NOT NULL THEN order_id END) AS promo_orders,
    SUM(CASE WHEN promo_code IS NOT NULL AND is_revenue_generating THEN total_amount_ghs ELSE 0 END) AS promo_gmv_ghs,

    -- Customer segment breakdown
    COUNT(DISTINCT CASE WHEN customer_segment = 'vip' THEN customer_id END) AS vip_customers,
    COUNT(DISTINCT CASE WHEN customer_segment = 'loyal' THEN customer_id END) AS loyal_customers,
    COUNT(DISTINCT CASE WHEN customer_segment = 'at_risk' THEN customer_id END) AS at_risk_customers,
    SUM(CASE WHEN customer_segment = 'vip' AND is_revenue_generating THEN total_amount_ghs ELSE 0 END) AS vip_gmv_ghs,

    -- Weather context
    MAX(weather_at_order_time) AS max_weather_intensity,
    AVG(rainfall_mm) AS avg_rainfall_mm,
    AVG(temperature_celsius) AS avg_temperature_celsius

  FROM orders
  GROUP BY 1, 2, 3, 4, 5
),

-- ============================================================
-- Derived rate metrics
-- ============================================================
with_rates AS (
  SELECT
    *,

    -- Order completion rate
    CASE WHEN total_orders > 0
      THEN ROUND(100.0 * completed_orders / total_orders, 2)
      ELSE 0
    END AS order_completion_rate_pct,

    -- Cancellation rate
    CASE WHEN total_orders > 0
      THEN ROUND(100.0 * cancelled_orders / total_orders, 2)
      ELSE 0
    END AS cancellation_rate_pct,

    -- On-time delivery rate
    CASE WHEN (on_time_deliveries + late_deliveries) > 0
      THEN ROUND(100.0 * on_time_deliveries / (on_time_deliveries + late_deliveries), 2)
      ELSE NULL
    END AS on_time_delivery_rate_pct,

    -- Net margin %
    CASE WHEN gross_platform_revenue_ghs > 0
      THEN ROUND(100.0 * net_platform_margin_ghs / gross_platform_revenue_ghs, 2)
      ELSE 0
    END AS net_margin_pct,

    -- Promo usage rate
    CASE WHEN total_orders > 0
      THEN ROUND(100.0 * promo_orders / total_orders, 2)
      ELSE 0
    END AS promo_usage_rate_pct,

    -- Promo ROI: GMV generated per GHS spent on promos
    CASE WHEN total_promo_cost_ghs > 0
      THEN ROUND(promo_gmv_ghs / total_promo_cost_ghs, 2)
      ELSE NULL
    END AS promo_roi_ratio,

    -- Average revenue per active merchant
    CASE WHEN active_merchants > 0
      THEN ROUND(gross_platform_revenue_ghs / active_merchants, 2)
      ELSE 0
    END AS revenue_per_active_merchant_ghs

  FROM daily_revenue
),

-- ============================================================
-- Period-over-period comparisons (WoW, MoM)
-- ============================================================
with_comparisons AS (
  SELECT
    curr.*,

    -- Week-over-week GMV change
    LAG(curr.gross_merchandise_value_ghs, 7) OVER (
      PARTITION BY curr.city, curr.merchant_category
      ORDER BY curr.order_date
    ) AS gmv_7d_ago_ghs,

    -- 28-day rolling average GMV (smooths weekly seasonality)
    AVG(curr.gross_merchandise_value_ghs) OVER (
      PARTITION BY curr.city, curr.merchant_category
      ORDER BY curr.order_date
      ROWS BETWEEN 27 PRECEDING AND CURRENT ROW
    ) AS gmv_28d_rolling_avg_ghs,

    -- Completed orders 7 days ago
    LAG(curr.completed_orders, 7) OVER (
      PARTITION BY curr.city, curr.merchant_category
      ORDER BY curr.order_date
    ) AS completed_orders_7d_ago

  FROM with_rates curr
)

SELECT
  *,

  -- WoW growth rates (computed after window functions)
  CASE WHEN gmv_7d_ago_ghs > 0
    THEN ROUND(100.0 * (gross_merchandise_value_ghs - gmv_7d_ago_ghs) / gmv_7d_ago_ghs, 2)
    ELSE NULL
  END AS gmv_wow_growth_pct,

  CASE WHEN completed_orders_7d_ago > 0
    THEN ROUND(100.0 * (completed_orders - completed_orders_7d_ago) / completed_orders_7d_ago, 2)
    ELSE NULL
  END AS orders_wow_growth_pct,

  -- Metadata
  CURRENT_TIMESTAMP AS mart_updated_at,
  '{{ run_started_at }}' AS dbt_run_started_at

FROM with_comparisons
ORDER BY order_date DESC, city, merchant_category
