{{ config(
    materialized='incremental',
    unique_key='product_version_key'
) }}

-- Source: {{ ref('snap_products') }}

WITH snapshot_log AS (
    SELECT * FROM {{ ref('snap_products') }}
)

SELECT
    
    {{ dbt_utils.generate_surrogate_key(['product_id', 'dbt_valid_from']) }} AS product_version_key,
    
    product_id,
    product_name,
    price,
    created_at,
    season,
    category_name,
    brand_name,
    supplier_name,
    
    -- reconstruct the true historical timeline
    last_update_ts AS valid_from,
   
    dbt_valid_to AS valid_to,
    dbt_valid_from

FROM snapshot_log

{% if is_incremental() %}
  WHERE dbt_valid_from > (SELECT max(dbt_valid_from) FROM {{ this }})
{% endif %}