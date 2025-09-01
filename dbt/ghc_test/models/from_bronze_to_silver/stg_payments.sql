{{ config(
    unique_key='payment_id'
) }}

WITH source AS (
    
    SELECT * FROM {{ source('da_bronze_layer', 'payments') }}
),

deduplicated_source AS ( 
    SELECT
        *,
        ROW_NUMBER() OVER(PARTITION BY payment_id ORDER BY database_update_time DESC) as row_num
    FROM source
),

final AS (
    SELECT
        
        CAST(payment_id AS INTEGER) AS payment_id,
        CAST(method AS VARCHAR(100)) AS method,
        CAST(status AS varchar(100)) AS status,
        CAST(paid_at AS date) AS paid_at,
        CAST(database_update_time AS TIMESTAMP) AS last_update_ts
    FROM deduplicated_source
    WHERE row_num = 1 
)



-------------------------------------------------------------------------------------
-------------------------------------------------------------------------------------

SELECT * FROM final
WHERE
    payment_id IS not NULL
    and method IS not NULL
    and status is not null
    AND paid_at IS not NULL
    and paid_at  <= {{ now_ts() }}

-------------------------------------------------------------------------------------
-------------------------------------------------------------------------------------
{% if is_incremental() %}
  AND last_update_ts > (SELECT max(last_update_ts) FROM {{ this }})
{% endif %}