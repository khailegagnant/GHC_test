{{ config(
    unique_key='tax_id'
) }}

WITH source AS (
    SELECT * FROM {{ source('da_bronze_layer', 'tax_rules') }}
),

deduplicated_source AS ( 
    SELECT
        *,
        ROW_NUMBER() OVER(PARTITION BY tax_id ORDER BY database_update_time DESC) as row_num
    FROM source
),

final AS (
    SELECT
        CAST(tax_id AS INTEGER) AS tax_id,
        CAST(product_id AS INTEGER) AS product_id,
        CAST(tax_rate AS INTEGER) AS tax_rate,
        CAST(region AS VARCHAR(50)) AS region,
        CAST(database_update_time AS TIMESTAMP) AS last_update_ts
    FROM deduplicated_source
    WHERE row_num = 1
)

-------------------------------------------------------------------------------------
-------------------------------------------------------------------------------------

SELECT * FROM final
WHERE
    tax_id IS NOT NULL
    AND product_id IS NOT NULL
    AND tax_rate IS NOT NULL
    and tax_rate >= 0
    AND region IS NOT NULL

-------------------------------------------------------------------------------------
-------------------------------------------------------------------------------------
{% if is_incremental() %}
  AND last_update_ts > (SELECT max(last_update_ts) FROM {{ this }})
{% endif %}
