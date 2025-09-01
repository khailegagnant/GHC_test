{{ config(
    unique_key='promotion_id'
) }}

WITH source AS (
    
    SELECT * FROM {{ source('da_bronze_layer', 'promotions') }}
),

deduplicated_source AS ( 
    SELECT
        *,
        ROW_NUMBER() OVER(PARTITION BY promotion_id ORDER BY database_update_time DESC) as row_num
    FROM source
),

final AS (
    SELECT
        
        CAST(promotion_id AS INTEGER) AS promotion_id,
        CAST(name AS VARCHAR(100)) AS promotion_name,
        CAST(start_date AS date) AS start_date,
        CAST(end_date AS date) AS end_date,
        CAST(database_update_time AS TIMESTAMP) AS last_update_ts
    FROM deduplicated_source
    WHERE row_num = 1 
)



-------------------------------------------------------------------------------------
-------------------------------------------------------------------------------------

SELECT * FROM final
WHERE
    promotion_id IS Not  NULL
    and promotion_name IS not NULL
    and start_date is NOT null
    AND end_date IS nOT NULL
    and start_date <= end_date
    

-------------------------------------------------------------------------------------
-------------------------------------------------------------------------------------
{% if is_incremental() %}
  AND last_update_ts > (SELECT max(last_update_ts) FROM {{ this }})
{% endif %}