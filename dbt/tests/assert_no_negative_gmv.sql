-- Singular test: no negative GMV in the revenue mart.
-- Returns rows that violate the constraint (dbt expects 0 rows = pass).
SELECT
    region_code,
    city,
    week_start,
    gmv_ghs
FROM {{ ref('mart_regional_growth') }}
WHERE gmv_ghs < 0
