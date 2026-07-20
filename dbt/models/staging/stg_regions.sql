{{ config(materialized='table', tags=['staging', 'reference']) }}

/*
  Staging model: stg_regions
  ============================
  Purpose: Platform region reference data.

  NOTE: This intentionally does NOT read from seeds/ghana_regions.csv (the
  official 16-region government scheme, 2-letter codes like 'GA', 'CE') —
  those codes don't match what the event generator actually emits
  (10-region historical scheme, 'GHA-XX' codes, see
  data_generator/profiles/ghana_profiles.py). Using the mismatched seed here
  would silently drop every join. seeds/platform_regions.csv instead mirrors
  the generator's own codes so this join is correct by construction.
*/

SELECT
  region_code,
  region_name,
  is_coastal
FROM {{ ref('platform_regions') }}