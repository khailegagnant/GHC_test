{{ config(
    unique_key='transaction_id'
) }}

WITH source AS (
    SELECT * FROM {{ source('da_bronze_layer', 'sales_transactions') }}
),

deduplicated_source AS ( 
    SELECT
        *,
        ROW_NUMBER() OVER(PARTITION BY transaction_id ORDER BY database_update_time DESC) as row_num
    FROM source
),

final AS (
    SELECT
        CAST(transaction_id AS INTEGER) AS transaction_id,
        CAST(customer_id AS INTEGER) AS customer_id,
        CAST(store_id AS INTEGER) AS store_id,
        CAST(employee_id AS INTEGER) AS employee_id,
        CAST(transaction_date AS DATE) AS transaction_date,
        CAST(total_amount AS DECIMAL(10,2)) AS total_amount,
        CAST(payment_id AS INTEGER) AS payment_id,
        CAST(database_update_time AS TIMESTAMP) AS last_update_ts
    FROM deduplicated_source
    WHERE row_num = 1 
)

-------------------------------------------------------------------------------------
-------------------------------------------------------------------------------------

SELECT * FROM final
WHERE
    transaction_id IS NOT NULL
    AND customer_id IS NOT NULL
    AND store_id IS NOT NULL
    AND employee_id IS NOT NULL
    AND transaction_date IS NOT NULL
    AND total_amount IS NOT NULL
    and total_amount >= 0
    AND payment_id IS NOT NULL
    AND transaction_date <= {{ now_ts() }}

-------------------------------------------------------------------------------------
-------------------------------------------------------------------------------------
{% if is_incremental() %}
  AND last_update_ts > (SELECT max(last_update_ts) FROM {{ this }})
{% endif %}
