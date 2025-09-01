{{ config(
    materialized='incremental',
    unique_key='customer_version_key'
) }}

-- Source: {{ ref('snap_customers') }}

WITH snapshot_log AS (
    SELECT * FROM {{ ref('snap_customers') }}
)

SELECT

    {{ dbt_utils.generate_surrogate_key(['customer_id', 'dbt_valid_from']) }} AS customer_version_key,
    
    customer_id,
    customer_name,
    email,
    loyalty_program_name,
    
  
    last_update_ts AS valid_from,

    dbt_valid_to AS valid_to,

    ------- tracks when the neww version was capturedd in the snapshot
    dbt_valid_from as dbt_valid_from

FROM snapshot_log

{% if is_incremental() %}

  WHERE dbt_valid_from > (SELECT max(dbt_valid_from) FROM {{ this }})
{% endif %}







-- -- Source: {{ ref('snap_customers') }}

-- WITH snapshot_log AS (
--     SELECT * FROM {{ ref('snap_customers') }}
-- )

-- SELECT
--     -- Create a new, stable surrogate key for EACH VERSION of the customer
--     {{ dbt_utils.generate_surrogate_key(['customer_id', 'dbt_valid_from']) }} AS customer_version_key,
    
--     customer_id,
--     customer_name,
--     email,
--     loyalty_program_name,
    

--     last_update_ts AS valid_from,
    
--     -- ...until the next version's update time,use the LEAD() window function to find that
--     LEAD(last_update_ts, 1) OVER (PARTITION BY customer_id ORDER BY last_update_ts) AS valid_to

-- FROM snapshot_log



