-- Singular test: heuristic churn tiers must only be known values.
SELECT customer_id, heuristic_churn_risk
FROM {{ ref('mart_customer_churn') }}
WHERE heuristic_churn_risk NOT IN ('low', 'medium', 'high', 'critical')
