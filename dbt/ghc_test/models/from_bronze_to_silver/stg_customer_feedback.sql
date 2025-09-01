{{ config(
    unique_key='feedback_id'
) }}

WITH source AS (
    SELECT * FROM {{ source('da_bronze_layer', 'customer_feedback') }}
),

deduplicated_source AS (
    SELECT
        *,
        ROW_NUMBER() OVER(PARTITION BY feedback_id ORDER BY database_update_time DESC) AS row_num
    FROM source
),

cleaned AS (
    SELECT
        feedback_id,
        customer_id,
        store_id,
        product_id,
        -- normalize rating, turn bad into 2
        CASE 
            WHEN LOWER(rating) = 'bad' THEN '2'
            ELSE rating
        END AS rating,
        comments,
        feedback_date,
        database_update_time
    FROM deduplicated_source
    WHERE row_num = 1
),

final AS (
    SELECT
        CAST(feedback_id AS INTEGER) AS feedback_id,
        CAST(customer_id AS INTEGER) AS customer_id,
        CAST(store_id AS INTEGER) AS store_id,
        CAST(product_id AS INTEGER) AS product_id,
        CAST(rating AS INTEGER) AS rating,  
        CAST(comments AS VARCHAR(255)) AS comments,
        CAST(feedback_date AS DATE) AS feedback_date,
        CAST(database_update_time AS TIMESTAMP) AS last_update_ts
    FROM cleaned
)

SELECT *
FROM final
WHERE
    feedback_id IS NOT NULL
    AND customer_id IS NOT NULL
    AND store_id IS NOT NULL
    AND product_id IS NOT NULL
    AND rating IS NOT NULL
    AND feedback_date IS NOT NULL
    AND feedback_date <= {{ now_ts() }}

{% if is_incremental() %}
  AND last_update_ts > (SELECT max(last_update_ts) FROM {{ this }})
{% endif %}
