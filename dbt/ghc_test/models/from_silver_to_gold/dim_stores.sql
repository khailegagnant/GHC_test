{{ config(
    materialized='incremental',
    unique_key='store_id'
) }}

SELECT
    s.store_id,
    s.store_name,
    s.location,
    e.employee_name AS manager_name,
    s.last_update_ts
FROM {{ ref('stg_stores') }} s
LEFT JOIN {{ ref('stg_employees') }} e
    ON s.manager_id = e.employee_id AND e.role = 'Manager'

{% if is_incremental() %}
  WHERE s.last_update_ts > (SELECT max(last_update_ts) FROM {{ this }})
{% endif %}