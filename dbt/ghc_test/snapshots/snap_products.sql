{% snapshot snap_products %}

{{
    config(
      target_schema='gold',
      unique_key='product_id',
      strategy='timestamp',
      updated_at='last_update_ts',
      invalidate_hard_deletes=True
    )
}}

SELECT
    p.product_id,
    p.product_name,
    p.price,
     p.created_at,
    p.season,
    c.category_name,
    b.brand_name,
    s.supplier_name,
    p.last_update_ts
FROM {{ ref('stg_products') }} p
LEFT JOIN {{ ref('stg_categories') }} c ON p.category_id = c.category_id
LEFT JOIN {{ ref('stg_brands') }} b ON p.brand_id = b.brand_id
LEFT JOIN {{ ref('stg_suppliers') }} s ON p.supplier_id = s.supplier_id

{% endsnapshot %}