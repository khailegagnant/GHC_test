{{ config(
    materialized='incremental',
    unique_key='promotion_id'
) }}

-- Source: {{ ref('stg_promotions') }}

SELECT
    promotion_id,
    promotion_name,
    start_date,
    end_date,
    last_update_ts
FROM {{ ref('stg_promotions') }}

{% if is_incremental() %}
  WHERE last_update_ts > (SELECT max(last_update_ts) FROM {{ this }})
{% endif %}