{{ config(
    materialized='table'
) }}

-- Source: Generated from scratch using the dbt_utils.date_spine macro.
-- Used in: fct_sales, fct_inventory_snapshots, fct_stock_movements, fct_returns,
--          fct_purchase_orders, fct_customer_feedback, fct_store_visits

WITH date_spine AS (
    {{ dbt_utils.date_spine(
        datepart="day",
        start_date="cast('2020-01-01' as date)",
        end_date="current_date + interval '6 year'"
       )
    }}
)

SELECT
    TO_CHAR(date_day, 'YYYYMMDD')::INTEGER AS date_key,
    date_day AS full_date,
    EXTRACT(YEAR FROM date_day) AS year,
    EXTRACT(QUARTER FROM date_day) AS quarter_of_year,
    EXTRACT(MONTH FROM date_day) AS month_of_year,
    TO_CHAR(date_day, 'Month') AS month_name,
    EXTRACT(ISODOW FROM date_day) AS day_of_week, -- monday  1 sunday is 7
    TO_CHAR(date_day, 'Day') AS day_of_week_name,
    EXTRACT(DAY FROM date_day) AS day_of_month,
    EXTRACT(DOY FROM date_day) AS day_of_year,
    EXTRACT(WEEK FROM date_day) AS week_of_year,
    CASE
        WHEN EXTRACT(ISODOW FROM date_day) IN (6, 7) THEN TRUE
        ELSE FALSE
    END AS is_weekend_flag
FROM date_spine