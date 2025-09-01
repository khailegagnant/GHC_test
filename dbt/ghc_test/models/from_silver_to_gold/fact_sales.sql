{{ config(
    materialized='incremental',
    unique_key='item_id',
    tags=['facts']
) }}

-- Source: {{ ref('stg_sales_items') }}, {{ ref('stg_sales_transactions') }}

WITH sales_items AS (
    SELECT * FROM {{ ref('stg_sales_items') }}
),
sales_transactions AS (
    SELECT * FROM {{ ref('stg_sales_transactions') }}
)

SELECT

    st.customer_id,
    si.product_id,
    st.store_id,
    st.employee_id,
    TO_CHAR(st.transaction_date, 'YYYYMMDD')::INTEGER AS date_key,

    -- measures
    si.quantity,
    si.unit_price,
    si.discount,
    si.tax,
    (si.quantity * (si.unit_price - si.discount)) AS net_amount,


    si.transaction_id,
    si.item_id,

    -- Timestamp for incremental loads
    si.last_update_ts

FROM sales_items si

INNER JOIN sales_transactions st ON si.transaction_id = st.transaction_id
INNER JOIN {{ ref('dim_customers') }} cust ON st.customer_id = cust.customer_id
INNER JOIN {{ ref('dim_products') }} prod ON si.product_id = prod.product_id
INNER JOIN {{ ref('dim_stores') }} store ON st.store_id = store.store_id
INNER JOIN {{ ref('dim_employees') }} emp ON st.employee_id = emp.employee_id

{% if is_incremental() %}
  WHERE si.last_update_ts > (SELECT max(last_update_ts) FROM {{ this }})
{% endif %}