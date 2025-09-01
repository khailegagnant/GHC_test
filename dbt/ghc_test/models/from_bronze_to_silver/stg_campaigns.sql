{{ config(
    unique_key='campaign_id'
) }}

WITH source AS (
    
    SELECT * FROM {{ source('da_bronze_layer', 'campaigns') }}
),

deduplicated_source AS ( 
    SELECT
        *,
        ROW_NUMBER() OVER(PARTITION BY campaign_id ORDER BY database_update_time DESC) as row_num
    FROM source
),

final AS (
    SELECT
        
        CAST(campaign_id AS INTEGER) AS campaign_id,
        CAST(name AS VARCHAR(100)) AS campaign_name,
        cast(budget as decimal(10,2)) AS budget,
        CAST(start_date AS date) AS start_date,
        CAST(end_date AS date) AS end_date,
        CAST(database_update_time AS TIMESTAMP) AS last_update_ts
    FROM deduplicated_source
    WHERE row_num = 1 
)



-------------------------------------------------------------------------------------
-------------------------------------------------------------------------------------

SELECT * FROM final
WHERE
    campaign_id IS not NULL
    and campaign_name IS not NULL
    and budget is not null
    and budget >= 0
    and start_date is not null
    AND end_date IS not NULL
    and start_date <= end_date
    

-------------------------------------------------------------------------------------
-------------------------------------------------------------------------------------
{% if is_incremental() %}
  AND last_update_ts > (SELECT max(last_update_ts) FROM {{ this }})
{% endif %}

order by campaign_id