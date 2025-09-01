{{ config(
    unique_key='order_id'
) }}

WITH source AS (
    SELECT * FROM {{ source('da_bronze_layer', 'purchase_orders') }}
),

deduplicated_source AS ( 
    SELECT
        *,
        ROW_NUMBER() OVER(PARTITION BY order_id ORDER BY database_update_time DESC) as row_num
    FROM source
),

final AS (
    SELECT
        CAST(order_id AS INTEGER) AS order_id,
        CAST(supplier_id AS INTEGER) AS supplier_id,
        CAST(order_date AS DATE) AS order_date,
        CAST(status AS VARCHAR(50)) AS status,
        CAST(database_update_time AS TIMESTAMP) AS last_update_ts
    FROM deduplicated_source
    WHERE row_num = 1 
)

-------------------------------------------------------------------------------------
-------------------------------------------------------------------------------------

SELECT * FROM final
WHERE
    order_id IS NULL
    OR supplier_id IS NULL
    OR order_date IS NULL
    OR status IS NULL
    OR order_date > {{ now_ts() }}

-------------------------------------------------------------------------------------
-------------------------------------------------------------------------------------
{% if is_incremental() %}
  AND last_update_ts > (SELECT max(last_update_ts) FROM {{ this }})
{% endif %}
