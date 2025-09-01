{{ config(
    materialized='incremental',
    unique_key='inventory_id',
    tags=['facts']
) }}

-- Source: {{ ref('stg_inventory') }}
-- Dimensions: dim_products, dim_stores, dim_date

SELECT

    inv.product_id,
    inv.store_id,
    TO_CHAR(inv.last_updated, 'YYYYMMDD')::INTEGER AS date_key,

    -- Measures
    inv.quantity AS quantity_on_hand,

    -- Degenerate Dimensions
    inv.inventory_id,

    -- timestamp for incremental loads
    inv.last_update_ts

FROM {{ ref('stg_inventory') }} inv
INNER JOIN {{ ref('dim_products') }} prod ON inv.product_id = prod.product_id
INNER JOIN {{ ref('dim_stores') }} store ON inv.store_id = store.store_id

{% if is_incremental() %}
  WHERE inv.last_update_ts > (SELECT max(last_update_ts) FROM {{ this }})
{% endif %}