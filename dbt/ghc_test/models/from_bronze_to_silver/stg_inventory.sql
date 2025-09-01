{{ config(
    unique_key='inventory_id'
) }}

WITH source AS (
    SELECT * FROM {{ source('da_bronze_layer', 'inventory') }}
),

deduplicated_source AS ( 
    SELECT
        *,
        ROW_NUMBER() OVER(PARTITION BY inventory_id ORDER BY database_update_time DESC) as row_num
    FROM source
),

final AS (
    SELECT
        CAST(inventory_id AS INTEGER) AS inventory_id,
        CAST(store_id AS INTEGER) AS store_id,
        CAST(product_id AS INTEGER) AS product_id,
        CAST(quantity AS INTEGER) AS quantity,
        CAST(last_updated AS DATE) AS last_updated,
        CAST(database_update_time AS TIMESTAMP) AS last_update_ts
    FROM deduplicated_source
    WHERE row_num = 1 
)

-------------------------------------------------------------------------------------
-------------------------------------------------------------------------------------

SELECT * FROM final
WHERE
    inventory_id IS NOT NULL
    AND store_id IS NOT NULL
    AND product_id IS NOT NULL
    AND quantity IS NOT NULL
    and quantity >= 0
    AND last_updated IS NOT NULL
    AND last_updated <= {{ now_ts() }}

-------------------------------------------------------------------------------------
-------------------------------------------------------------------------------------
{% if is_incremental() %}
  AND last_update_ts > (SELECT max(last_update_ts) FROM {{ this }})
{% endif %}
