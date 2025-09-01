{{ config(
    unique_key='store_id'
) }}

WITH source AS (
    
    SELECT * FROM {{ source('da_bronze_layer', 'stores') }}
),

deduplicated_source AS ( 
    SELECT
        *,
        ROW_NUMBER() OVER(PARTITION BY store_id ORDER BY database_update_time DESC) as row_num
    FROM source
),

final AS (
    SELECT
        
        CAST(store_id AS INTEGER) AS store_id,
        CAST(name AS VARCHAR(100)) AS store_name,
        CAST(location AS varchar(100)) AS location,
        CAST(manager_id AS smallint) AS manager_id,
        CAST(database_update_time AS TIMESTAMP) AS last_update_ts
    FROM deduplicated_source
    WHERE row_num = 1 
)



-------------------------------------------------------------------------------------
-------------------------------------------------------------------------------------

SELECT * FROM final
WHERE
    store_id IS NOT NULL
    AND manager_id IS NOT NULL

-------------------------------------------------------------------------------------
-------------------------------------------------------------------------------------
{% if is_incremental() %}
  AND last_update_ts > (SELECT max(last_update_ts) FROM {{ this }})
{% endif %}