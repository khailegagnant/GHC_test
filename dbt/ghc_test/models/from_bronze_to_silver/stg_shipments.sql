{{ config(
    unique_key='shipment_id'
) }}

WITH source AS (
    SELECT * FROM {{ source('da_bronze_layer', 'shipments') }}
),

deduplicated_source AS ( 
    SELECT
        *,
        ROW_NUMBER() OVER(PARTITION BY shipment_id ORDER BY database_update_time DESC) as row_num
    FROM source
),

final AS (
    SELECT
        CAST(shipment_id AS INTEGER) AS shipment_id,
        CAST(order_id AS INTEGER) AS order_id,
        CAST(store_id AS INTEGER) AS store_id,
        CAST(shipped_date AS DATE) AS shipped_date,
        CAST(received_date AS DATE) AS received_date,
        CAST(database_update_time AS TIMESTAMP) AS last_update_ts
    FROM deduplicated_source
    WHERE row_num = 1 
)

-------------------------------------------------------------------------------------
-------------------------------------------------------------------------------------

SELECT * FROM final
WHERE
    shipment_id IS NOT NULL
    AND order_id IS NOT NULL
    AND store_id IS NOT NULL
    AND shipped_date IS NOT NULL
    AND received_date IS NOT NULL
    AND shipped_date <= {{ now_ts() }}
    AND received_date <= {{ now_ts() }}
    and received_date >= shipped_date

-------------------------------------------------------------------------------------
-------------------------------------------------------------------------------------
{% if is_incremental() %}
  AND last_update_ts > (SELECT max(last_update_ts) FROM {{ this }})
{% endif %}
