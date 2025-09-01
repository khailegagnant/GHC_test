{{ config(
    unique_key='movement_id'
) }}

WITH source AS (
    SELECT * FROM {{ source('da_bronze_layer', 'stock_movements') }}
),

deduplicated_source AS ( 
    SELECT
        *,
        ROW_NUMBER() OVER(PARTITION BY movement_id ORDER BY database_update_time DESC) as row_num
    FROM source
),

final AS (
    SELECT
        CAST(movement_id AS INTEGER) AS movement_id,
        CAST(product_id AS INTEGER) AS product_id,
        CAST(store_id AS INTEGER) AS store_id,
        CAST(movement_type AS VARCHAR(20)) AS movement_type,
        CAST(CAST(quantity AS FLOAT) AS INTEGER)as quantity,
        CAST(movement_date AS DATE) AS movement_date,
        CAST(database_update_time AS TIMESTAMP) AS last_update_ts
    FROM deduplicated_source
    WHERE row_num = 1 
)

-------------------------------------------------------------------------------------
-------------------------------------------------------------------------------------

SELECT * FROM final
WHERE
    movement_id IS NOT NULL
    AND product_id IS NOT NULL
    AND store_id IS NOT NULL
    AND movement_type IS NOT NULL
    AND quantity IS NOT NULL
    and quantity > 0
    AND movement_date IS NOT NULL
    AND movement_date <= {{ now_ts() }}

-------------------------------------------------------------------------------------
-------------------------------------------------------------------------------------
{% if is_incremental() %}
  AND last_update_ts > (SELECT max(last_update_ts) FROM {{ this }})
{% endif %}
