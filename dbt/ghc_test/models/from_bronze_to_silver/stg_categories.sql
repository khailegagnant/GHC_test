{{ config(
    unique_key='category_id'
) }}

WITH source AS (
    
    SELECT * FROM {{ source('da_bronze_layer', 'categories') }}
),

deduplicated_source AS ( 
    SELECT
        *,
        ROW_NUMBER() OVER(PARTITION BY category_id ORDER BY database_update_time DESC) as row_num
    FROM source
),

final AS (
    SELECT
        
        CAST(category_id AS INTEGER) AS category_id,
        CAST(name AS VARCHAR(30)) AS category_name,
        CAST(database_update_time AS TIMESTAMP) AS last_update_ts
    FROM deduplicated_source
    WHERE row_num = 1 
)



-------------------------------------------------------------------------------------
-------------------------------------------------------------------------------------

SELECT * FROM final
WHERE
    category_id IS NOT NULL
    AND category_name IS NOT NULL

-------------------------------------------------------------------------------------
-------------------------------------------------------------------------------------
{% if is_incremental() %}
  AND last_update_ts > (SELECT max(last_update_ts) FROM {{ this }})
{% endif %}


order by category_id

