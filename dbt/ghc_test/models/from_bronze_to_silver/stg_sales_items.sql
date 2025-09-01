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
    item_id IS NOT NULL
    AND transaction_id IS NOT NULL
    AND product_id IS NOT NULL
    AND quantity IS NOT NULL
    and quantity > 0
    and unit_price >= 0
    and discount >= 0
    and tax >= 0
    AND unit_price IS NOT NULL
    AND discount IS NOT NULL
    AND tax IS NOT NULL

-------------------------------------------------------------------------------------
-------------------------------------------------------------------------------------
{% if is_incremental() %}
  AND last_update_ts > (SELECT max(last_update_ts) FROM {{ this }})
{% endif %}
