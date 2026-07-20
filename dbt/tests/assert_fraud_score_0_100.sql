-- Singular test: fraud signal score must be 0–100.
SELECT entity_id, entity_type, fraud_signal_score
FROM {{ ref('mart_fraud_signals') }}
WHERE fraud_signal_score < 0 OR fraud_signal_score > 100
