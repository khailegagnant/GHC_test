{{ config(
    materialized='incremental',
    unique_key='visit_id',
    tags=['facts']
) }}

-- Source: {{ ref('stg_store_visits') }}
-- Dimensions: dim_customers, dim_stores, dim_date

SELECT
    -- Foreign Keys (using natural business keys)
    vis.customer_id,
    vis.store_id,
    TO_CHAR(vis.visit_date, 'YYYYMMDD')::INTEGER AS date_key,

    -- Measures
    1 AS visit_count,
    vis.visit_id,

    -- timestamp for incremental loads
    vis.last_update_ts

FROM {{ ref('stg_store_visits') }} vis

INNER JOIN {{ ref('dim_customers') }} cust ON vis.customer_id = cust.customer_id
INNER JOIN {{ ref('dim_stores') }} store ON vis.store_id = store.store_id

{% if is_incremental() %}
  WHERE vis.last_update_ts > (SELECT max(last_update_ts) FROM {{ this }})
{% endif %}