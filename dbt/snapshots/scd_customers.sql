{% snapshot scd_customers %}

{{
  config(
    target_schema='snapshots',
    unique_key='customer_id',
    strategy='check',
    check_cols=[
      'customer_segment',
      'city',
      'is_active',
      'total_lifetime_value_ghs',
      'customer_ltv_bucket'
    ],
    invalidate_hard_deletes=True,
    tags=['snapshot', 'scd2', 'customers']
  )
}}

/*
  SCD Type 2 Snapshot: scd_customers
  =====================================
  Purpose: Track how customer attributes change over time.

  Why SCD Type 2 here?
  A customer's segment is not static. They move:
    new → occasional → loyal → vip (growth path)
    loyal → at_risk → churned (decay path)

  Without SCD Type 2, we lose the ability to answer:
  "What segment was this customer in when they made their
   highest-value order 6 months ago?"

  This is critical for:
  - Attribution analysis (did the promotion cause the segment upgrade?)
  - Churn post-mortems (when did decline start?)
  - ML training data (historical segment labels for supervised learning)

  dbt snapshot mechanics:
  - strategy='check': Track changes when check_cols differ
  - Adds: dbt_scd_id, dbt_updated_at, dbt_valid_from, dbt_valid_to
  - dbt_valid_to IS NULL = current record
  - dbt_valid_to IS NOT NULL = historical record

  Interview point: "How do you handle SCD in a streaming system?"
  In streaming, you'd use MERGE with Delta Lake WHEN MATCHED THEN UPDATE,
  and keep a separate history table with dbt_valid_from/to maintained
  in Spark rather than dbt. The pattern is the same; the engine differs.
*/

SELECT
  customer_id,
  city,
  region_code,
  customer_segment,
  customer_ltv_bucket,
  total_lifetime_value_ghs,
  total_orders,
  is_active,
  registered_at,
  last_order_at,
  updated_at

FROM {{ ref('stg_customers') }}

{% endsnapshot %}
