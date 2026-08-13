{{ config(
    materialized='table',
    file_format='delta'
) }}

SELECT
    c.customer_id,
    c.full_name,
    c.email,
    c.loyalty_tier,
    c.country,
    COUNT(DISTINCT f.order_id) AS total_orders,
    SUM(f.total_amount) AS lifetime_revenue,
    AVG(f.total_amount) AS average_order_value,
    MIN(f.order_created_at) AS first_order_date,
    MAX(f.order_created_at) AS last_order_date
FROM {{ ref('dim_customers') }} c
LEFT JOIN {{ ref('fact_orders') }} f ON c.customer_id = f.customer_id
GROUP BY 1, 2, 3, 4, 5
ORDER BY lifetime_revenue DESC