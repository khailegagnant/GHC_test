{{ config(
unique_key='history_id'
) }}


WITH source AS (
SELECT * FROM {{ source('da_bronze_layer', 'pricing_history') }}
),


deduplicated_source AS (
SELECT
*,
ROW_NUMBER() OVER(PARTITION BY history_id ORDER BY database_update_time DESC) AS row_num
FROM source
),

cleaned AS (
SELECT
CAST(history_id AS INTEGER)              AS history_id,
CAST(product_id AS INTEGER)              AS product_id,
CAST(price AS DECIMAL(10,2))             AS price,
CAST(effective_date AS DATE)             AS effective_date,
CAST(database_update_time AS TIMESTAMP)  AS last_update_ts
FROM deduplicated_source
WHERE row_num = 1
),



ordered_history AS (
SELECT
product_id,
history_id,
price,
effective_date,
LAG(effective_date) OVER (
PARTITION BY product_id
ORDER BY effective_date
) AS prev_effective_date,
last_update_ts
FROM cleaned
)


SELECT *
FROM ordered_history
WHERE
history_id IS NOT NULL
AND product_id IS NOT NULL
AND price IS NOT NULL
AND price >= 0
AND effective_date IS NOT NULL
AND effective_date <= {{ now_ts() }}
-- dates must go forwards
AND (prev_effective_date IS NULL OR effective_date >= prev_effective_date)



{% if is_incremental() %}
AND last_update_ts > (SELECT MAX(last_update_ts) FROM {{ this }})
{% endif %}