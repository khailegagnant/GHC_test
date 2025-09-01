{{ config(
    unique_key='visit_id'
) }}

WITH source AS (
    SELECT * FROM {{ source('da_bronze_layer', 'store_visits') }}
),

deduplicated_source AS ( 
    SELECT
        *,
        ROW_NUMBER() OVER(PARTITION BY visit_id ORDER BY database_update_time DESC) as row_num
    FROM source
),

final AS (
    SELECT
        CAST(visit_id AS INTEGER) AS visit_id,
        CAST(customer_id AS INTEGER) AS customer_id,
        CAST(store_id AS INTEGER) AS store_id,
        CAST(visit_date AS DATE) AS visit_date,
        CAST(database_update_time AS TIMESTAMP) AS last_update_ts
    FROM deduplicated_source
    WHERE row_num = 1
)

-------------------------------------------------------------------------------------
-------------------------------------------------------------------------------------

SELECT * FROM final
WHERE
    visit_id IS NOT NULL
    AND customer_id IS NOT NULL
    AND store_id IS NOT NULL
    AND visit_date IS NOT NULL
    AND visit_date <= {{ now_ts() }}

-------------------------------------------------------------------------------------
-------------------------------------------------------------------------------------
{% if is_incremental() %}
  AND last_update_ts > (SELECT max(last_update_ts) FROM {{ this }})
{% endif %}
