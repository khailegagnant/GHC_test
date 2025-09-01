{{ config(
    materialized='incremental',
    unique_key='campaign_id'
) }}

-- Source: {{ ref('stg_campaigns') }}

SELECT
    campaign_id,
    campaign_name,
    budget,
    start_date,
    end_date,
    last_update_ts
FROM {{ ref('stg_campaigns') }}

{% if is_incremental() %}
  WHERE last_update_ts > (SELECT max(last_update_ts) FROM {{ this }})
{% endif %}