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
    product_id IS not NULL
    and product_name IS not NULL
    and category_id is not null
    and brand_id IS not NULL
    and supplier_id IS not null
    and price is not null
    and price >= 0
    and created_at is not null
    and season is not null
    and created_at <= {{ now_ts() }}
    
    

-------------------------------------------------------------------------------------
------------------------------------------------------------------------------------
{% if is_incremental() %}
  AND last_update_ts > (SELECT max(last_update_ts) FROM {{ this }})
{% endif %}