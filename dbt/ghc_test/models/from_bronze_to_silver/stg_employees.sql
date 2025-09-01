{{ config(
    unique_key='employee_id'
) }}

WITH source AS (
    
    SELECT * FROM {{ source('da_bronze_layer', 'employees') }}
),

deduplicated_source AS ( 
    SELECT
        *,
        ROW_NUMBER() OVER(PARTITION BY employee_id ORDER BY database_update_time DESC) as row_num
    FROM source
),

final AS (
    SELECT
        
        CAST(employee_id AS INTEGER) AS employee_id,
        CAST(name AS VARCHAR(100)) AS employee_name,
        CAST(role AS varchar(100)) AS role,
        CAST(store_id AS int) AS store_id,        
        CAST(database_update_time AS TIMESTAMP) AS last_update_ts
    FROM deduplicated_source
    WHERE row_num = 1 
)



-------------------------------------------------------------------------------------
-------------------------------------------------------------------------------------

SELECT * FROM final
WHERE
    employee_id IS not NULL
    and employee_name IS not NULL
    and role is not null
    and store_id is not null
    
    

-------------------------------------------------------------------------------------
------------------------------------------------------------------------------------
{% if is_incremental() %}
  AND last_update_ts > (SELECT max(last_update_ts) FROM {{ this }})
{% endif %}