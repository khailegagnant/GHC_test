{{ config(
    unique_key='supplier_id'
) }}

WITH source AS (
    SELECT * FROM {{ source('da_bronze_layer', 'suppliers') }}
),

deduplicated_source AS ( 
    SELECT
        *,
        ROW_NUMBER() OVER(PARTITION BY supplier_id ORDER BY database_update_time DESC) as row_num
    FROM source
),

final AS (
    SELECT
        CAST(supplier_id AS INTEGER) AS supplier_id,
        CAST(name AS varchar(100)) AS supplier_name,
        CAST(contact_info AS varchar(100)) AS contact_info,
        CAST(database_update_time AS TIMESTAMP) AS last_update_ts
    FROM deduplicated_source
    WHERE row_num = 1 
)

-------------------------------------------------------------------------------------
-------------------------------------------------------------------------------------

SELECT * FROM final
WHERE
    supplier_id IS NOT NULL
    AND supplier_name IS NOT NULL
    


-------------------------------------------------------------------------------------
-------------------------------------------------------------------------------------
{% if is_incremental() %}
  AND last_update_ts > (SELECT max(last_update_ts) FROM {{ this }})
{% endif %}
