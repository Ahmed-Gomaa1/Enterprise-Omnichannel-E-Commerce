{{ config(
    materialized='incremental',
    unique_key='order_id',
    incremental_strategy='merge',
    file_format='delta'
) }}
WITH order_items AS (
    SELECT * FROM {{ source('silver', 'order_items') }}
),
orders AS (
    SELECT * FROM {{ source('silver', 'orders') }}
),
payments AS (
    SELECT * FROM {{ source('silver', 'payments') }}
)

SELECT
    -- Primary Key
    oi.item_id,
    
    -- Foreign Keys
    oi.order_id,
    oi.product_id,
    o.customer_id,
    CAST(DATE_FORMAT(o.created_at, 'yyyyMMdd') AS INT) AS date_key,
    MD5(COALESCE(o.order_source, 'Unknown')) AS channel_id,
    COALESCE(MD5(p.payment_method), 'Unknown') AS payment_method_id,
    
    -- Line Item Measures
    oi.quantity,
    oi.unit_price,
    oi.item_discount,
    oi.subtotal AS line_item_subtotal,
    
    -- Denormalized Order Context (For easy BI filtering without joins)
    o.order_status,
    o.shipping_city,
    o.total_amount AS order_total_amount,
    
    o.created_at AS order_created_at

FROM order_items oi
INNER JOIN orders o ON oi.order_id = o.order_id
LEFT JOIN payments p ON o.order_id = p.order_id

{% if is_incremental() %}
  WHERE o.updated_at > (SELECT MAX(order_created_at) FROM {{ this }})
{% endif %}