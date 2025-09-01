{{ config(
    unique_key='brand_id'
) }}

WITH source AS (
    
    SELECT * FROM {{ source('da_bronze_layer', 'brands') }}
),

deduplicated_source AS ( 
    SELECT
        *,
        ROW_NUMBER() OVER(PARTITION BY brand_id ORDER BY database_update_time DESC) as row_num
    FROM source
),

final AS (
    SELECT
        
        CAST(brand_id AS INTEGER) AS brand_id,
        CAST(name AS VARCHAR(20)) AS brand_name,
        CAST(database_update_time AS TIMESTAMP) AS last_update_ts
    FROM deduplicated_source
    WHERE row_num = 1 
)



-------------------------------------------------------------------------------------
-------------------------------------------------------------------------------------

SELECT * FROM final
WHERE
    brand_id IS NOT NULL
    AND brand_name IS NOT NULL


-------------------------------------------------------------------------------------
-------------------------------------------------------------------------------------
{% if is_incremental() %}
  AND last_update_ts > (SELECT max(last_update_ts) FROM {{ this }})
{% endif %}

order by brand_id
