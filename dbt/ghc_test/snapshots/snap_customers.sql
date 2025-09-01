{% snapshot snap_customers %}

{{
    config(
      target_schema='gold',
      unique_key='customer_id',
      strategy='timestamp',
      updated_at='last_update_ts',
      invalidate_hard_deletes=True
    )
}}

SELECT
    c.customer_id as customer_id,
    c.customer_name as customer_name,
    c.email as email,
    c.phone as phone,
    c.created_at as created_at,
    COALESCE(lp.loyalty_program_name, 'No Program') AS loyalty_program_name,
    COALESCE(lp.points_per_dollar, 0) AS points_per_dollar,
    c.last_update_ts
FROM {{ ref('stg_customers') }} c
LEFT JOIN {{ ref('stg_loyalty_programs') }} lp
    ON c.loyalty_program_id = lp.loyalty_program_id

{% endsnapshot %}