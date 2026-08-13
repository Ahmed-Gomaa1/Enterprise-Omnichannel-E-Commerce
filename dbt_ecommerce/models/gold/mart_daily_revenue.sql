{{ config(
    materialized='table',
    file_format='delta'
) }}

SELECT
    d.date_day,
    d.year,
    d.month,
    d.quarter,
    COUNT(DISTINCT f.order_id) AS total_orders,
    SUM(f.total_amount) AS total_revenue,
    SUM(f.discount_amount) AS total_discounts,
    SUM(f.shipping_cost) AS total_shipping_cost,
    -- Calculate Net Revenue
    SUM(f.total_amount) - SUM(f.discount_amount) AS net_revenue
FROM {{ ref('fact_orders') }} f
JOIN {{ ref('dim_date') }} d ON f.date_key = d.date_key
GROUP BY 1, 2, 3, 4
ORDER BY d.date_day DESC