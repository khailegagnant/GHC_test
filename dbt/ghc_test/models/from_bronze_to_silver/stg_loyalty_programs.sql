{{ config(
    unique_key='loyalty_program_id'
) }}

WITH source AS (
    
    SELECT * FROM {{ source('da_bronze_layer', 'loyalty_programs') }}
),

deduplicated_source AS ( 
    SELECT
        *,
        ROW_NUMBER() OVER(PARTITION BY loyalty_program_id ORDER BY database_update_time DESC) as row_num
    FROM source
),

final AS (
    SELECT
        
        CAST(loyalty_program_id AS INTEGER) AS loyalty_program_id,
        CAST(name AS VARCHAR(100)) AS loyalty_program_name,
        CAST(points_per_dollar AS smallint) AS points_per_dollar,
        CAST(database_update_time AS TIMESTAMP) AS last_update_ts
    FROM deduplicated_source
    WHERE row_num = 1 
)



-------------------------------------------------------------------------------------
-------------------------------------------------------------------------------------

SELECT * FROM final
WHERE
    loyalty_program_id IS NOT NULL
    and points_per_dollar IS NOT NULL
    and points_per_dollar >= 0
    AND loyalty_program_name IS NOT NULL

-------------------------------------------------------------------------------------
-------------------------------------------------------------------------------------
{% if is_incremental() %}
  AND last_update_ts > (SELECT max(last_update_ts) FROM {{ this }})
{% endif %}