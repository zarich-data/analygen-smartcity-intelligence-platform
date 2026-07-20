-- mart_rider_allocation.sql
-- Gold layer: daily rider supply vs demand by city/hour.
-- Powers the Operations dashboard and rider allocation recommendations.
--
-- NOTE: fixed several field-name mismatches against the real schemas —
-- `region` -> `region_code` (real column name), `delivery_time_minutes` ->
-- `actual_delivery_minutes`, `rider_status LIKE 'en_route%'` -> real
-- values are idle|assigned|picking_up|delivering|returning (no 'en_route'
-- status exists), `temperature_c` -> `temperature_celsius`, and
-- order_status compared against the real UPPERCASE enum values.

{{
  config(
    materialized='incremental',
    unique_key=['city', 'region_code', 'allocation_date', 'hour_of_day'],
    on_schema_change='sync_all_columns',
    tags=['mart', 'operations', 'rider_allocation', 'daily']
  )
}}

WITH hourly_demand AS (
    SELECT
        city,
        region_code,
        DATE(event_timestamp)                             AS allocation_date,
        EXTRACT(HOUR FROM event_timestamp)::INT           AS hour_of_day,
        COUNT(DISTINCT order_id)                          AS orders_placed,
        COUNT(DISTINCT CASE WHEN order_status = 'DELIVERED' THEN order_id END) AS orders_fulfilled,
        AVG(CASE WHEN order_status = 'DELIVERED' THEN actual_delivery_minutes END) AS avg_delivery_min,
        SUM(total_amount_ghs)                             AS gmv_ghs
    FROM {{ ref('stg_orders') }}
    {% if is_incremental() %}
    WHERE event_timestamp >= (SELECT MAX(allocation_date) - INTERVAL '7 days' FROM {{ this }})
    {% endif %}
    GROUP BY city, region_code, DATE(event_timestamp), EXTRACT(HOUR FROM event_timestamp)
),

hourly_supply AS (
    SELECT
        city,
        region_code,
        ping_date                                         AS allocation_date,
        EXTRACT(HOUR FROM event_timestamp)::INT           AS hour_of_day,
        COUNT(DISTINCT rider_id)                          AS riders_online,
        COUNT(DISTINCT CASE WHEN rider_status IN ('assigned','picking_up','delivering','returning') THEN rider_id END) AS riders_busy,
        COUNT(DISTINCT CASE WHEN rider_status = 'idle' THEN rider_id END) AS riders_available,
        AVG(speed_kmh)                                    AS fleet_avg_speed_kmh
    FROM {{ ref('stg_riders_gps') }}
    {% if is_incremental() %}
    WHERE ping_date >= (SELECT MAX(allocation_date) - INTERVAL '7 days' FROM {{ this }})
    {% endif %}
    GROUP BY city, region_code, ping_date, EXTRACT(HOUR FROM event_timestamp)
),

weather_context AS (
    SELECT
        city,
        region_code,
        observation_date                                  AS allocation_date,
        EXTRACT(HOUR FROM observation_hour)::INT          AS hour_of_day,
        AVG(temperature_celsius)                          AS temperature_celsius,
        SUM(rainfall_mm)                                  AS rainfall_mm,
        MAX(is_raining::INT)::BOOL                        AS is_raining
    FROM {{ ref('stg_weather') }}
    GROUP BY city, region_code, observation_date, EXTRACT(HOUR FROM observation_hour)
),

performance AS (
    SELECT
        city,
        performance_date                                  AS allocation_date,
        AVG(completion_rate_pct)                          AS avg_rider_completion_pct,
        AVG(avg_delivery_time_min)                        AS avg_rider_delivery_min,
        SUM(deliveries_completed)                         AS total_deliveries
    FROM {{ ref('int_rider_performance') }}
    GROUP BY city, performance_date
)

SELECT
    d.city,
    d.region_code,
    d.allocation_date,
    d.hour_of_day,

    -- Demand
    COALESCE(d.orders_placed, 0)                          AS orders_placed,
    COALESCE(d.orders_fulfilled, 0)                       AS orders_fulfilled,
    ROUND(COALESCE(d.avg_delivery_min, 0)::NUMERIC, 2)    AS avg_delivery_min,
    ROUND(COALESCE(d.gmv_ghs, 0)::NUMERIC, 2)             AS gmv_ghs,

    -- Supply
    COALESCE(s.riders_online, 0)                          AS riders_online,
    COALESCE(s.riders_busy, 0)                            AS riders_busy,
    COALESCE(s.riders_available, 0)                       AS riders_available,
    ROUND(COALESCE(s.fleet_avg_speed_kmh, 0)::NUMERIC, 2) AS fleet_avg_speed_kmh,

    -- Supply/demand ratio
    CASE WHEN COALESCE(s.riders_available, 0) > 0
         THEN ROUND(COALESCE(d.orders_placed, 0)::NUMERIC / s.riders_available, 2)
    END                                                    AS demand_per_available_rider,

    -- Allocation recommendation
    CASE
        WHEN COALESCE(s.riders_available, 0) = 0 AND COALESCE(d.orders_placed, 0) > 0 THEN 'critical_shortage'
        WHEN COALESCE(d.orders_placed, 0)::NUMERIC / NULLIF(s.riders_available, 0) > 3 THEN 'undersupplied'
        WHEN COALESCE(d.orders_placed, 0)::NUMERIC / NULLIF(s.riders_available, 0) < 0.5 THEN 'oversupplied'
        ELSE 'balanced'
    END                                                    AS supply_status,

    -- Weather context
    w.temperature_celsius,
    w.rainfall_mm,
    COALESCE(w.is_raining, FALSE)                         AS is_raining,

    -- Daily rider performance
    p.avg_rider_completion_pct,
    p.avg_rider_delivery_min,

    NOW()                                                  AS computed_at

FROM hourly_demand d
LEFT JOIN hourly_supply   s ON d.city = s.city AND d.region_code = s.region_code AND d.allocation_date = s.allocation_date AND d.hour_of_day = s.hour_of_day
LEFT JOIN weather_context w ON d.city = w.city AND d.region_code = w.region_code AND d.allocation_date = w.allocation_date AND d.hour_of_day = w.hour_of_day
LEFT JOIN performance     p ON d.city = p.city AND d.allocation_date = p.allocation_date