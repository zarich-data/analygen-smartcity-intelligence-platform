-- stg_riders_gps.sql
-- GPS ping events from rider mobile devices; 30-second cadence.
--
-- NOTE: rewritten to match the actual RiderGPSEvent schema
-- (data_generator/core/schemas.py) — the original version referenced a
-- ping_id / active_order_id / bearing_degrees / battery_level / flat
-- latitude,longitude that don't exist. The real event has event_id (from
-- BaseEvent), order_id, heading_degrees, battery_pct, and lat/lng nested
-- inside a `location` struct (GeoLocation), not flat top-level columns.

{{
  config(
    materialized='incremental',
    unique_key='event_id',
    incremental_strategy='delete+insert',
    on_schema_change='sync_all_columns',
    tags=['staging', 'riders', 'hourly'],
    partition_by={'field': 'ping_date', 'data_type': 'date'}
  )
}}

WITH raw AS (
    SELECT * FROM {{ source('bronze', 'riders_gps') }}
    {% if is_incremental() %}
    WHERE ingestion_timestamp > (SELECT MAX(ingestion_timestamp) FROM {{ this }})
    {% endif %}
),

deduplicated AS (
    SELECT *,
        ROW_NUMBER() OVER (PARTITION BY event_id ORDER BY ingestion_timestamp DESC) AS row_num
    FROM raw
),

cleaned AS (
    SELECT
        event_id,
        rider_id,
        order_id                                          AS active_order_id,

        -- Location is nested under `location` (GeoLocation struct) in the
        -- raw event, not flat top-level columns.
        CAST(location.latitude  AS DOUBLE PRECISION)      AS latitude,
        CAST(location.longitude AS DOUBLE PRECISION)      AS longitude,
        CAST(location.accuracy_meters AS NUMERIC(8,2))    AS accuracy_meters,
        LOWER(TRIM(city))                                 AS city,
        location.region_code                              AS region_code,

        -- Speed / bearing
        CAST(speed_kmh AS NUMERIC(6,2))                   AS speed_kmh,
        CAST(heading_degrees AS NUMERIC(6,2))             AS heading_degrees,

        -- Rider status at this ping
        LOWER(TRIM(rider_status))                         AS rider_status, -- idle | assigned | picking_up | delivering | returning
        CAST(battery_pct AS INTEGER)                      AS battery_pct,

        CAST(event_timestamp AS TIMESTAMP)                AS event_timestamp,
        CAST(ingestion_timestamp AS TIMESTAMP)            AS ingestion_timestamp,
        DATE_TRUNC('day', CAST(event_timestamp AS TIMESTAMP)) AS ping_date

    FROM deduplicated
    WHERE row_num = 1
      AND event_id IS NOT NULL
      AND rider_id IS NOT NULL
      -- Ghana lat/lng guard
      AND CAST(location.latitude  AS DOUBLE PRECISION) BETWEEN 4.5  AND 11.5
      AND CAST(location.longitude AS DOUBLE PRECISION) BETWEEN -3.5 AND 1.5
)

SELECT * FROM cleaned
