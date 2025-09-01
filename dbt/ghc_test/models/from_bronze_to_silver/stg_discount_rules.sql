{{ config(
    unique_key='rule_id'
) }}

WITH source AS (
    SELECT * FROM {{ source('da_bronze_layer', 'discount_rules') }}
),

deduplicated_source AS ( 
    SELECT
        *,
        ROW_NUMBER() OVER(PARTITION BY rule_id ORDER BY database_update_time DESC) as row_num
    FROM source
),

final AS (
    SELECT
        CAST(rule_id AS INTEGER) AS rule_id,
        CAST(product_id AS INTEGER) AS product_id,
        CAST(discount_type AS VARCHAR(50)) AS discount_type,
        COALESCE(CAST(value AS DECIMAL(10,2)), 0) AS discount_value,
        CAST(valid_from AS DATE) AS valid_from,
        CAST(valid_to AS DATE) AS valid_to,
        CAST(database_update_time AS TIMESTAMP) AS last_update_ts
    FROM deduplicated_source
    WHERE row_num = 1
)

-------------------------------------------------------------------------------------
-------------------------------------------------------------------------------------

SELECT * FROM final
WHERE
    rule_id IS NOT NULL
    AND product_id IS NOT NULL
    AND discount_type IS NOT NULL
    
    and discount_value >= 0
    AND valid_from IS NOT NULL
    AND valid_to IS NOT NULL
    
    AND valid_from <= valid_to

-------------------------------------------------------------------------------------
-------------------------------------------------------------------------------------
{% if is_incremental() %}
  AND last_update_ts > (SELECT max(last_update_ts) FROM {{ this }})
{% endif %}
