-- =============================================================================
-- Analygen dbt Macros
-- =============================================================================
-- Reusable Jinja macros to keep models DRY and enforce consistency.
-- All macros documented with purpose and usage examples.
-- =============================================================================


-- -----------------------------------------------------------------------------
-- Macro: ghana_region_label
-- Returns the human-readable region name for a region_code column.
-- Usage: {{ ghana_region_label('region_code') }}
-- -----------------------------------------------------------------------------
{% macro ghana_region_label(region_code_col) %}
  CASE {{ region_code_col }}
    WHEN 'GHA-GA' THEN 'Greater Accra'
    WHEN 'GHA-AH' THEN 'Ashanti'
    WHEN 'GHA-WE' THEN 'Western'
    WHEN 'GHA-CE' THEN 'Central'
    WHEN 'GHA-EA' THEN 'Eastern'
    WHEN 'GHA-NR' THEN 'Northern'
    WHEN 'GHA-VO' THEN 'Volta'
    WHEN 'GHA-BA' THEN 'Brong-Ahafo'
    WHEN 'GHA-UP' THEN 'Upper East'
    WHEN 'GHA-UW' THEN 'Upper West'
    ELSE 'Unknown Region'
  END
{% endmacro %}


-- -----------------------------------------------------------------------------
-- Macro: safe_divide
-- Null-safe division. Returns NULL instead of divide-by-zero errors.
-- Usage: {{ safe_divide('numerator_col', 'denominator_col') }}
-- -----------------------------------------------------------------------------
{% macro safe_divide(numerator, denominator) %}
  CASE
    WHEN {{ denominator }} = 0 OR {{ denominator }} IS NULL THEN NULL
    ELSE ROUND(CAST({{ numerator }} AS NUMERIC) / CAST({{ denominator }} AS NUMERIC), 4)
  END
{% endmacro %}


-- -----------------------------------------------------------------------------
-- Macro: pct_of_total
-- Calculates a column as percentage of its window total.
-- Usage: {{ pct_of_total('revenue_ghs', ['city', 'order_date']) }}
-- -----------------------------------------------------------------------------
{% macro pct_of_total(value_col, partition_cols) %}
  ROUND(
    100.0 * {{ value_col }} / NULLIF(
      SUM({{ value_col }}) OVER (
        PARTITION BY {{ partition_cols | join(', ') }}
      ),
      0
    ),
    2
  )
{% endmacro %}


-- -----------------------------------------------------------------------------
-- Macro: rolling_avg
-- N-day rolling average over a date-ordered window.
-- Usage: {{ rolling_avg('gmv_ghs', 'order_date', ['city'], 7) }}
-- -----------------------------------------------------------------------------
{% macro rolling_avg(value_col, date_col, partition_cols, days) %}
  AVG({{ value_col }}) OVER (
    PARTITION BY {{ partition_cols | join(', ') }}
    ORDER BY {{ date_col }}
    ROWS BETWEEN {{ days - 1 }} PRECEDING AND CURRENT ROW
  )
{% endmacro %}


-- -----------------------------------------------------------------------------
-- Macro: generate_date_spine
-- Generates a complete date spine (no gaps) for a given range.
-- Critical for time-series analysis — ensures missing days show as 0 not NULL.
-- Usage: {{ generate_date_spine('2022-01-01', '2025-12-31') }}
-- -----------------------------------------------------------------------------
{% macro generate_date_spine(start_date, end_date) %}
  WITH date_spine AS (
    {{ dbt_utils.date_spine(
        datepart="day",
        start_date="cast('" ~ start_date ~ "' as date)",
        end_date="cast('" ~ end_date ~ "' as date)"
    ) }}
  )
  SELECT CAST(date_day AS DATE) AS date_day FROM date_spine
{% endmacro %}


-- -----------------------------------------------------------------------------
-- Macro: classify_delivery_performance
-- Standardized delivery performance classification used across multiple models.
-- Usage: {{ classify_delivery_performance('actual_minutes', 'estimated_minutes') }}
-- -----------------------------------------------------------------------------
{% macro classify_delivery_performance(actual_col, estimated_col) %}
  CASE
    WHEN {{ actual_col }} IS NULL THEN 'unknown'
    WHEN {{ actual_col }} <= {{ estimated_col }} * 0.85 THEN 'excellent'   -- >15% faster than estimate
    WHEN {{ actual_col }} <= {{ estimated_col }} * 1.05 THEN 'on_time'     -- Within 5% of estimate
    WHEN {{ actual_col }} <= {{ estimated_col }} * 1.25 THEN 'slightly_late' -- 5-25% over
    WHEN {{ actual_col }} <= {{ estimated_col }} * 1.50 THEN 'late'         -- 25-50% over
    ELSE 'very_late'                                                         -- >50% over estimate
  END
{% endmacro %}


-- -----------------------------------------------------------------------------
-- Macro: momo_provider_label
-- Human-readable label for MoMo provider codes.
-- Usage: {{ momo_provider_label('payment_provider') }}
-- -----------------------------------------------------------------------------
{% macro momo_provider_label(provider_col) %}
  CASE {{ provider_col }}
    WHEN 'MTN_MOMO'     THEN 'MTN Mobile Money'
    WHEN 'TELECEL_CASH' THEN 'Telecel Cash'
    WHEN 'AIRTELTIGO'   THEN 'AirtelTigo Money'
    WHEN 'ZEEPAY'       THEN 'Zeepay'
    WHEN 'CARD'         THEN 'Card Payment'
    WHEN 'CASH'         THEN 'Cash on Delivery'
    ELSE 'Other'
  END
{% endmacro %}


-- -----------------------------------------------------------------------------
-- Macro: is_business_hours
-- Returns TRUE if timestamp falls within Ghana business hours (8am-8pm WAT).
-- Used to segment operational vs off-hours orders.
-- Usage: {{ is_business_hours('event_timestamp') }}
-- -----------------------------------------------------------------------------
{% macro is_business_hours(ts_col) %}
  EXTRACT(HOUR FROM {{ ts_col }}) BETWEEN 8 AND 19
{% endmacro %}


-- -----------------------------------------------------------------------------
-- Macro: days_since
-- Calculates days between a date column and today (or a reference date).
-- Usage: {{ days_since('last_order_at') }}
-- -----------------------------------------------------------------------------
{% macro days_since(date_col, reference_date='CURRENT_DATE') %}
  DATE_PART('day', {{ reference_date }} - CAST({{ date_col }} AS DATE))
{% endmacro %}


-- -----------------------------------------------------------------------------
-- Macro: record_pipeline_metadata
-- Post-hook macro to record model run statistics into metadata.pipeline_runs.
-- Add to model config: post_hook="{{ record_pipeline_metadata(this) }}"
-- -----------------------------------------------------------------------------
{% macro record_pipeline_metadata(model) %}
  INSERT INTO metadata.pipeline_runs
    (pipeline_name, run_type, status, start_time, end_time)
  VALUES (
    '{{ model }}',
    'dbt_model',
    'success',
    '{{ run_started_at }}',
    CURRENT_TIMESTAMP
  )
  ON CONFLICT DO NOTHING
{% endmacro %}

-- -----------------------------------------------------------------------------
-- Macro: generate_schema_name (dbt override)
-- Makes custom schemas (silver/gold/reference) used as-is, rather than
-- dbt's default behavior of concatenating them with the target schema
-- (e.g. "analygen_gold"). Grafana's dashboard queries and Metabase both
-- expect bare schema names ("gold.mart_...", "silver.stg_..."), matching
-- how this project's dashboards were authored.
-- -----------------------------------------------------------------------------
{% macro generate_schema_name(custom_schema_name, node) -%}
    {%- if custom_schema_name is none -%}
        {{ target.schema }}
    {%- else -%}
        {{ custom_schema_name | trim }}
    {%- endif -%}
{%- endmacro %}