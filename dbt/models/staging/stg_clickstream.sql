-- stg_clickstream.sql
-- Mobile app and web clickstream / session-funnel events.
--
-- NOTE: rewritten to match the actual ClickstreamEvent schema
-- (data_generator/core/schemas.py) — the original version referenced
-- page_name/platform/device_type/funnel_stage/utm_*/session_duration_s
-- fields that don't exist anywhere in the generator. The real event has
-- event_name/screen_name/os/device_model/app_version + a free-form
-- `properties` JSON blob whose keys vary by event_name.

{{
  config(
    materialized='incremental',
    unique_key='event_id',
    incremental_strategy='delete+insert',
    on_schema_change='sync_all_columns',
    tags=['staging', 'clickstream', 'daily']
  )
}}

WITH raw AS (
    SELECT * FROM {{ source('bronze', 'clickstream') }}
    {% if is_incremental() %}
    WHERE CAST(ingestion_timestamp AS TIMESTAMP) > (SELECT MAX(ingestion_timestamp) FROM {{ this }})
    {% endif %}
),  

deduplicated AS (
    -- Kafka at-least-once delivery can redeliver the same message after a
    -- consumer restart, producing a genuine duplicate event_id in Bronze.
    SELECT *,
        ROW_NUMBER() OVER (PARTITION BY event_id ORDER BY ingestion_timestamp DESC) AS row_num
    FROM raw
),

cleaned AS (
    SELECT
        event_id,
        session_id,
        customer_id,   -- NULL for anonymous visitors
        LOWER(TRIM(event_name))    AS event_name,    -- app_open | search | view_merchant | view_item | add_to_cart | apply_promo | checkout_start | payment_select | order_confirmed
        LOWER(TRIM(screen_name))   AS screen_name,
        LOWER(TRIM(os))            AS os,             -- ios | android
        device_model,
        app_version,
        LOWER(TRIM(city))          AS city,

        -- Funnel stage grouping, derived from event_name (see
        -- data_generator/events/multi_domain_generator.py CLICKSTREAM_FUNNEL)
        CASE LOWER(TRIM(event_name))
          WHEN 'app_open'        THEN 'discovery'
          WHEN 'search'          THEN 'browse'
          WHEN 'view_merchant'   THEN 'browse'
          WHEN 'view_item'       THEN 'browse'
          WHEN 'add_to_cart'     THEN 'cart'
          WHEN 'apply_promo'     THEN 'cart'
          WHEN 'checkout_start'  THEN 'checkout'
          WHEN 'payment_select'  THEN 'checkout'
          WHEN 'order_confirmed' THEN 'post_order'
          ELSE 'other'
        END AS funnel_stage,

        -- Free-form event metadata (varies by event_name: query, merchant_id,
        -- promo_code, provider). Kept as JSON text rather than guessing which
        -- keys are present on which rows.
        to_json(properties) AS properties_json,

        CAST(event_timestamp AS TIMESTAMP)             AS event_timestamp,
        CAST(ingestion_timestamp AS TIMESTAMP)         AS ingestion_timestamp,
        DATE_TRUNC('day', event_timestamp)             AS event_date

    FROM deduplicated
    WHERE row_num = 1
      AND event_id IS NOT NULL
      AND event_timestamp IS NOT NULL

)

SELECT * FROM cleaned
