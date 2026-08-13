{{ config(
    materialized='table',
    file_format='delta'
) }}

SELECT
    product_id,
    product_name,
    category,
    brand,
    cost_price,
    unit_price,
    ROUND(unit_price - cost_price, 2) AS unit_profit,
    stock_quantity,
    created_at AS product_created_at,
    updated_at AS price_last_updated
FROM {{ source('silver', 'products') }}
WHERE product_id IS NOT NULL