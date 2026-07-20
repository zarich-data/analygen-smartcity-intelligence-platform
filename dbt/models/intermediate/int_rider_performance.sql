-- int_rider_performance.sql
-- Daily rider performance roll-up.
-- Joins GPS pings + order events to compute per-rider daily KPIs.

{{
  config(
    materialized='incremental',
    unique_key=['rider_id', 'performance_date'],
    on_schema_change='sync_all_columns',
    tags=['intermediate', 'riders', 'daily']
  )
}}

WITH daily_deliveries AS (
    SELECT
        o.rider_id,
        DATE(o.event_timestamp)                                   AS performance_date,
        -- A rider may deliver across more than one city on a given day in
        -- theory; take the city they delivered from most that day as their
        -- representative city for downstream geo joins (mart_rider_allocation).
        MODE(o.city)                                              AS city,
        COUNT(DISTINCT o.order_id)                                AS deliveries_attempted,
        COUNT(DISTINCT CASE WHEN o.order_status = 'DELIVERED' THEN o.order_id END) AS deliveries_completed,
        SUM(CASE WHEN o.order_status = 'DELIVERED' THEN o.total_amount_ghs ELSE 0 END) AS gmv_delivered_ghs,
        AVG(CASE WHEN o.order_status = 'DELIVERED' THEN o.actual_delivery_minutes END) AS avg_delivery_time_min,
        MIN(o.event_timestamp)                                    AS shift_start,
        MAX(o.event_timestamp)                                    AS shift_end
    FROM {{ ref('stg_orders') }} o
    WHERE o.rider_id IS NOT NULL
    {% if is_incremental() %}
    AND DATE(o.event_timestamp) >= (SELECT MAX(performance_date) - INTERVAL '3 days' FROM {{ this }})
    {% endif %}
    GROUP BY o.rider_id, DATE(o.event_timestamp)
),

gps_stats AS (
    SELECT
        rider_id,
        ping_date                                                 AS performance_date,
        COUNT(*)                                                  AS ping_count,
        SUM(CASE WHEN rider_status = 'idle' THEN 1 ELSE 0 END)   AS idle_pings,
        -- Real rider_status values (see stg_riders_gps.sql / RiderGPSEvent):
        -- idle | assigned | picking_up | delivering | returning — there is
        -- no 'en_route%' status in the actual data.
        SUM(CASE WHEN rider_status IN ('assigned','picking_up','delivering','returning') THEN 1 ELSE 0 END) AS active_pings,
        AVG(speed_kmh)                                            AS avg_speed_kmh,
        MAX(speed_kmh)                                            AS max_speed_kmh,
        -- Approximate km ridden: speed × 30s interval ÷ 3600
        SUM(speed_kmh * 30.0 / 3600.0)                           AS est_km_ridden
    FROM {{ ref('stg_riders_gps') }}
    {% if is_incremental() %}
    WHERE ping_date >= (SELECT MAX(performance_date) - INTERVAL '3 days' FROM {{ this }})
    {% endif %}
    GROUP BY rider_id, ping_date
),

combined AS (
    SELECT
        COALESCE(d.rider_id, g.rider_id)                          AS rider_id,
        COALESCE(d.performance_date, g.performance_date)          AS performance_date,
        d.city,

        -- Delivery KPIs
        COALESCE(d.deliveries_attempted, 0)                       AS deliveries_attempted,
        COALESCE(d.deliveries_completed, 0)                       AS deliveries_completed,
        CASE
            WHEN COALESCE(d.deliveries_attempted, 0) > 0
            THEN ROUND(d.deliveries_completed::NUMERIC / d.deliveries_attempted * 100, 2)
            ELSE NULL
        END                                                        AS completion_rate_pct,
        COALESCE(d.gmv_delivered_ghs, 0)                          AS gmv_delivered_ghs,
        ROUND(COALESCE(d.avg_delivery_time_min, 0)::NUMERIC, 2)   AS avg_delivery_time_min,

        -- Activity
        COALESCE(g.ping_count, 0)                                 AS gps_ping_count,
        COALESCE(g.idle_pings, 0)                                 AS idle_pings,
        COALESCE(g.active_pings, 0)                               AS active_pings,
        CASE
            WHEN COALESCE(g.ping_count, 0) > 0
            THEN ROUND(g.active_pings::NUMERIC / g.ping_count * 100, 2)
            ELSE NULL
        END                                                        AS utilisation_rate_pct,
        ROUND(COALESCE(g.avg_speed_kmh, 0)::NUMERIC, 2)           AS avg_speed_kmh,
        ROUND(COALESCE(g.est_km_ridden, 0)::NUMERIC, 2)           AS est_km_ridden,

        -- Performance tier
        CASE
            WHEN COALESCE(d.deliveries_completed, 0) >= 20
                 AND CASE WHEN COALESCE(d.deliveries_attempted,0)>0 THEN d.deliveries_completed::NUMERIC/d.deliveries_attempted ELSE 0 END >= 0.95
            THEN 'elite'
            WHEN COALESCE(d.deliveries_completed, 0) >= 10 THEN 'standard'
            WHEN COALESCE(d.deliveries_completed, 0) > 0   THEN 'developing'
            ELSE 'inactive'
        END                                                        AS performance_tier

    FROM daily_deliveries d
    FULL OUTER JOIN gps_stats g
        ON d.rider_id = g.rider_id AND d.performance_date = g.performance_date
)

SELECT * FROM combined