{{ config(
    unique_key='item_id'
) }}

WITH source AS (
    SELECT * FROM {{ source('da_bronze_layer', 'sales_items') }}
),

deduplicated_source AS ( 
    SELECT
        *,
        ROW_NUMBER() OVER(PARTITION BY item_id ORDER BY database_update_time DESC) as row_num
    FROM source
),

final AS (
    SELECT
        CAST(item_id AS INTEGER) AS item_id,
        CAST(transaction_id AS INTEGER) AS transaction_id,
        CAST(product_id AS INTEGER) AS product_id,
        CAST(quantity AS INTEGER) AS quantity,
        CAST(unit_price AS DECIMAL(10,2)) AS unit_price,
        CAST(discount AS DECIMAL(10,2)) AS discount,
        CAST(tax AS DECIMAL(10,2)) AS tax,
        CAST(database_update_time AS TIMESTAMP) AS last_update_ts
    FROM deduplicated_source
    WHERE row_num = 1 
)

-------------------------------------------------------------------------------------
-------------------------------------------------------------------------------------

SELECT * FROM final
WHERE
    item_id IS NULL
    OR transaction_id IS NULL
    OR product_id IS NULL
    or quantity <= 0
    or unit_price < 0
    or discount < 0
    or tax < 0
    OR quantity IS NULL
    OR unit_price IS NULL
    OR discount IS NULL
    OR tax IS NULL

-------------------------------------------------------------------------------------
-------------------------------------------------------------------------------------
{% if is_incremental() %}
  AND last_update_ts > (SELECT max(last_update_ts) FROM {{ this }})
{% endif %}
