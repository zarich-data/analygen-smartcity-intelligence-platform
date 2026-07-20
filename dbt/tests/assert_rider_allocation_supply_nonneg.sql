-- Singular test: rider supply counts must not be negative.
SELECT city, allocation_date, hour_of_day, riders_online, riders_available
FROM {{ ref('mart_rider_allocation') }}
WHERE riders_online < 0 OR riders_available < 0
