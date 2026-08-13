{{ config(
    materialized='incremental',
    unique_key='order_id',
    incremental_strategy='merge',
    file_format='delta'
) }}

WITH orders AS (
    SELECT * FROM {{ source('silver', 'orders') }}
),
payments AS (
    SELECT * FROM {{ source('silver', 'payments') }}
)

SELECT
    -- Primary Key
    o.order_id,
    
    -- Foreign Keys to Dimensions
    o.customer_id,
    CAST(DATE_FORMAT(o.created_at, 'yyyyMMdd') AS INT) AS date_key,
    MD5(COALESCE(o.order_source, 'Unknown')) AS channel_id,
    COALESCE(MD5(p.payment_method), 'Unknown') AS payment_method_id,
    
    -- Order Context & Logistics (Degenerate Dimensions)
    o.order_status,
    o.shipping_city,
    
    -- Financial Measures (Order Level)
    o.subtotal_amount,
    o.discount_amount,
    o.tax_amount,
    o.shipping_cost,
    o.total_amount,
    
    -- Payment Context
    p.payment_status,
    p.payment_timestamp,
    o.created_at AS order_created_at


FROM {{ source('silver', 'orders') }} o
LEFT JOIN {{ source('silver', 'payments') }} p ON o.order_id = p.order_id

{% if is_incremental() %}
  WHERE o.updated_at > (SELECT MAX(order_created_at) FROM {{ this }})
{% endif %}