{{ config(
    unique_key='product_id'
) }}

WITH source AS (
    
    SELECT * FROM {{ source('da_bronze_layer', 'products') }}
),

deduplicated_source AS ( 
    SELECT
        *,
        ROW_NUMBER() OVER(PARTITION BY product_id ORDER BY database_update_time DESC) as row_num
    FROM source
),

final AS (
    SELECT
        
        CAST(product_id AS INTEGER) AS product_id,
        CAST(name AS VARCHAR(100)) AS product_name,
        CAST(category_id AS INt) AS category_id,
        CAST(brand_id AS INt) AS brand_id,
        CAST(supplier_id AS INt) AS supplier_id,
        cast(price AS DECIMAL(10,2)) AS price,
        CAST(created_at AS DATE) AS created_at,
        CAST(season AS varchar(20)) AS season,        
        CAST(database_update_time AS TIMESTAMP) AS last_update_ts
    FROM deduplicated_source
    WHERE row_num = 1 
)



-------------------------------------------------------------------------------------
-------------------------------------------------------------------------------------

SELECT * FROM final
WHERE
    product_id IS  NULL
    or product_name IS  NULL
    or category_id is null
    or brand_id IS  NULL
    or supplier_id IS  null
    or price is  null
    or price < 0
    or created_at is  null
    or season is  null
    or created_at > {{ now_ts() }}
    
    

-------------------------------------------------------------------------------------
------------------------------------------------------------------------------------
{% if is_incremental() %}
  AND last_update_ts > (SELECT max(last_update_ts) FROM {{ this }})
{% endif %}