{{ config(
    materialized='incremental',
    unique_key='supplier_id'
) }}

-- Source: {{ ref('stg_suppliers') }}
-- Used in: dim_products, fct_purchase_orders

SELECT
    supplier_id,
    supplier_name,
    contact_info,
    last_update_ts
FROM {{ ref('stg_suppliers') }}

{% if is_incremental() %}
  WHERE last_update_ts > (SELECT max(last_update_ts) FROM {{ this }})
{% endif %}