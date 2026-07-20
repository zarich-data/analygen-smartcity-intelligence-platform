-- stg_weather.sql
-- Hourly weather observations per city. Used for demand correlation.
--
-- NOTE: rewritten to match the actual WeatherEvent schema
-- (data_generator/core/schemas.py) — the original version referenced
-- observation_timestamp/temperature_c/feels_like_c/wind_direction/
-- sky_condition/region, none of which exist. The real event has
-- event_timestamp, temperature_celsius, region_code, and a
-- rainfall_intensity enum (none|light|moderate|heavy|severe) rather than
-- a derived is_raining flag computed from a feels-like temperature.

{{
  config(
    materialized='incremental',
    unique_key='observation_id',
    incremental_strategy='delete+insert',
    on_schema_change='sync_all_columns',
    tags=['staging', 'weather', 'hourly']
  )
}}

WITH raw AS (
    SELECT * FROM {{ source('bronze', 'weather') }}
    {% if is_incremental() %}
    WHERE ingestion_timestamp > (SELECT MAX(ingestion_timestamp) FROM {{ this }})
    {% endif %}
),

cleaned AS (
    SELECT
        {{ dbt_utils.generate_surrogate_key(['city', 'event_timestamp']) }} AS observation_id,
        LOWER(TRIM(city))                                      AS city,
        region_code,
        CAST(event_timestamp AS TIMESTAMP)                     AS event_timestamp,
        DATE_TRUNC('hour', event_timestamp)                    AS observation_hour,
        DATE_TRUNC('day',  event_timestamp)                    AS observation_date,

        -- Temperature (°C)
        CAST(temperature_celsius AS NUMERIC(5,2))              AS temperature_celsius,

        -- Rain / humidity
        CAST(rainfall_mm   AS NUMERIC(6,2))                    AS rainfall_mm,
        CAST(humidity_pct  AS NUMERIC(5,2))                    AS humidity_pct,
        LOWER(TRIM(rainfall_intensity))                        AS rainfall_intensity, -- none | light | moderate | heavy | severe
        CASE WHEN LOWER(TRIM(rainfall_intensity)) IN ('moderate','heavy','severe') THEN TRUE ELSE FALSE END AS is_raining,

        -- Wind / visibility
        CAST(wind_speed_kmh AS NUMERIC(6,2))                   AS wind_speed_kmh,
        CAST(visibility_km AS NUMERIC(6,2))                    AS visibility_km,

        CAST(ingestion_timestamp AS TIMESTAMP)                 AS ingestion_timestamp

    FROM raw
    WHERE city IS NOT NULL
      AND event_timestamp IS NOT NULL
)

SELECT * FROM cleaned
