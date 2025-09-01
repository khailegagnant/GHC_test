{{ config(
    materialized='incremental',
    unique_key='employee_id'
) }}

-- Source: {{ ref('stg_employees') }}

SELECT
    employee_id,
    employee_name,
    role,
    store_id,
    last_update_ts
FROM {{ ref('stg_employees') }}

{% if is_incremental() %}
  WHERE last_update_ts > (SELECT max(last_update_ts) FROM {{ this }})
{% endif %}