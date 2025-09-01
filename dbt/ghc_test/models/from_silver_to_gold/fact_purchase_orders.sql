{{ config(
    materialized='incremental',
    unique_key='order_id',
    tags=['facts']
) }}

-- Source: {{ ref('stg_purchase_orders') }}, {{ ref('stg_shipments') }}

WITH purchase_orders AS (
    SELECT * FROM {{ ref('stg_purchase_orders') }}
),
-- shipments AS (
--     SELECT * FROM {{ ref('stg_shipments') }}
-- )


shipments AS (
    SELECT
        order_id,
        MIN(shipped_date) AS first_shipped_date,
        MAX(received_date) AS last_received_date,
        -- have to agg store_id unfortunately
        MIN(store_id) AS store_id,
        MAX(last_update_ts) AS last_update_ts
    FROM {{ ref('stg_shipments') }}
    GROUP BY 1
)

SELECT
    -- Foreign Keys (using natural business keys)
    po.supplier_id,
    s.store_id,
    TO_CHAR(po.order_date, 'YYYYMMDD')::INTEGER AS order_date_key,
    TO_CHAR(s.first_shipped_date, 'YYYYMMDD')::INTEGER AS shipped_date_key,
    TO_CHAR(s.last_received_date, 'YYYYMMDD')::INTEGER AS received_date_key,

    -- Measures 
    s.last_received_date - s.first_shipped_date AS shipping_duration_days,
    

    -- Degenerate Dimensions
    po.order_id,
    po.status,
    
    -- timestamp for incremental loads
    GREATEST(po.last_update_ts, s.last_update_ts) AS last_update_ts

FROM purchase_orders po
INNER JOIN shipments s ON po.order_id = s.order_id

{% if is_incremental() %}
  WHERE GREATEST(po.last_update_ts, s.last_update_ts) > (SELECT max(last_update_ts) FROM {{ this }})
{% endif %}