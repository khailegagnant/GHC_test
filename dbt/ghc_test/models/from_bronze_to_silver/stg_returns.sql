{{ config(
    unique_key='return_id'
) }}

WITH source AS (
    SELECT * FROM {{ source('da_bronze_layer', 'returns') }}
),

deduplicated_source AS ( 
    SELECT
        *,
        ROW_NUMBER() OVER(PARTITION BY return_id ORDER BY database_update_time DESC) as row_num
    FROM source
),

final AS (
    SELECT
        CAST(return_id AS INTEGER) AS return_id,
        CAST(item_id AS INTEGER) AS item_id,
        CAST(reason AS VARCHAR(100)) AS reason,
        CAST(return_date AS DATE) AS return_date,
        CAST(database_update_time AS TIMESTAMP) AS last_update_ts
    FROM deduplicated_source
    WHERE row_num = 1
)

-------------------------------------------------------------------------------------
-------------------------------------------------------------------------------------

SELECT * FROM final
WHERE
    return_id IS NOT NULL
    AND item_id IS NOT NULL
    AND reason IS NOT NULL
    AND return_date IS NOT NULL
    AND return_date <= {{ now_ts() }}

-------------------------------------------------------------------------------------
-------------------------------------------------------------------------------------
{% if is_incremental() %}
  AND last_update_ts > (SELECT max(last_update_ts) FROM {{ this }})
{% endif %}
