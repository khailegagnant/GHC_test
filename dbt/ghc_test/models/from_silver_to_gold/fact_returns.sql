{{ config(
    materialized='incremental',
    unique_key='return_id',
    tags=['facts']
) }}

-- Source: {{ ref('stg_returns') }}, {{ ref('stg_sales_items') }}, {{ ref('stg_sales_transactions') }}

-- CTE 1: Get the transaction details
WITH sales_transactions_base AS (
    SELECT
        transaction_id,
        customer_id,
        store_id,
        transaction_date
    FROM {{ ref('stg_sales_transactions') }}
),

-- CTE 2: Join returns to their original sales item
returned_items AS (
    SELECT
        r.return_id,
        r.return_date,
        r.reason,
        r.last_update_ts,
        si.transaction_id,
        si.product_id,
        si.unit_price
    FROM {{ ref('stg_returns') }} r
    INNER JOIN {{ ref('stg_sales_items') }} si ON r.item_id = si.item_id
)

-- Final SELECT: Join the two views together
SELECT
    st.customer_id,
    ri.product_id,
    st.store_id,
    TO_CHAR(ri.return_date, 'YYYYMMDD')::INTEGER AS date_key,

    -- Measures
    1 AS return_quantity, 
    (-1 * ri.unit_price) AS return_amount,
    
    -- Degenerate Dimensions
    ri.return_id,
    ri.transaction_id, 
    ri.reason,        

    -- Timestamp for incremental loads
    ri.last_update_ts

FROM returned_items ri

INNER JOIN sales_transactions_base st ON ri.transaction_id = st.transaction_id

inner JOIN {{ ref('dim_customers') }} cust ON st.customer_id = cust.customer_id
inner JOIN {{ ref('dim_products') }} prod ON ri.product_id = prod.product_id
inner JOIN {{ ref('dim_stores') }} store ON st.store_id = store.store_id

{% if is_incremental() %}
  WHERE ri.last_update_ts > (SELECT max(last_update_ts) FROM {{ this }})
{% endif %}



















-- -- Source: {{ ref('stg_sales_transactions') }}   {{ ref('stg_sales_items') }} 


-- WITH sales_transactions_base AS (
--     SELECT
--         transaction_id,
--         customer_id,
--         store_id,
--         transaction_date
--     FROM {{ ref('stg_sales_transactions') }}
-- ),


-- returned_items AS (
--     SELECT
--         r.return_id,
--         r.return_date,
--         r.reason,
--         r.last_update_ts,
--         si.transaction_id,
--         si.product_id,
--         si.unit_price
--     FROM {{ ref('stg_returns') }} r
--     INNER JOIN {{ ref('stg_sales_items') }} si ON r.item_id = si.item_id
-- )


-- SELECT
    
--     st.customer_id,
--     ri.product_id,
--     st.store_id,
--     TO_CHAR(ri.return_date, 'YYYYMMDD')::INTEGER AS date_key,

--     -- measures
--     1 AS return_quantity, 
--     (-1 * ri.unit_price) AS return_amount,

    
--     ri.return_id,
--     ri.transaction_id, 
--     ri.reason,        

--     -- Timestamp for incremental loads
--     ri.last_update_ts

-- FROM returned_items ri
-- INNER JOIN sales_transactions_base st ON st.transaction_id = st.transaction_id
-- inner JOIN {{ ref('dim_customers') }} cust ON st.customer_id = cust.customer_id
-- inner JOIN {{ ref('dim_products') }} prod ON ri.product_id = prod.product_id
-- inner JOIN {{ ref('dim_stores') }} store ON st.store_id = store.store_id

-- {% if is_incremental() %}
--   WHERE ri.last_update_ts > (SELECT max(last_update_ts) FROM {{ this }})
-- {% endif %}


















