{{ config(
    unique_key='customer_id'
) }}

WITH source AS (
    
    SELECT * FROM {{ source('da_bronze_layer', 'customers') }}
),

deduplicated_source AS ( 
    SELECT
        *,
        ROW_NUMBER() OVER(PARTITION BY customer_id ORDER BY database_update_time DESC) as row_num
    FROM source
),

final AS (
    SELECT
        
        CAST(customer_id AS INTEGER) AS customer_id,
        CAST(name AS VARCHAR(100)) AS customer_name,
        cast(email as VARCHAR(100)) AS email,
        CAST(phone AS varchar(20)) AS phone,
        CAST(loyalty_program_id AS int) AS loyalty_program_id,
        CAST(created_at AS date) AS created_at,
        CAST(database_update_time AS TIMESTAMP) AS last_update_ts
    FROM deduplicated_source
    WHERE row_num = 1 
)



-------------------------------------------------------------------------------------
-------------------------------------------------------------------------------------

SELECT * FROM final
WHERE
    customer_id IS not NULL
    and customer_name IS not NULL

    AND created_at IS not NULL
    and loyalty_program_id is not null
    and created_at <=  {{ now_ts() }}
    

-------------------------------------------------------------------------------------
------------------------------------------------------------------------------------
{% if is_incremental() %}
  AND last_update_ts > (SELECT max(last_update_ts) FROM {{ this }})
{% endif %}