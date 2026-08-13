{{ config(
    materialized='incremental',
    unique_key='event_id',
    incremental_strategy='merge',
    file_format='delta'
) }}
WITH clickstream AS (
    SELECT * FROM {{ source('silver', 'clickstream_events') }}
),
utm_dims AS (
    SELECT * FROM {{ ref('dim_utm_campaigns') }}
),
valid_customers AS (
    SELECT customer_id FROM {{ ref('dim_customers') }}
)

SELECT
    c.event_id,
    
    -- Map to -1 if customer doesn't exist in dimension
    COALESCE(vc.customer_id, -1) AS customer_id,
    
    c.product_id,
    c.session_id,
    
    -- Foreign Keys
    CAST(DATE_FORMAT(c.event_timestamp, 'yyyyMMdd') AS INT) AS date_key,
    MD5(COALESCE(c.platform, 'Unknown')) AS channel_id,
    
    -- Link to Marketing Attribution Dimension
    u.campaign_id,
    
    -- Event Attributes
    c.event_type,
    c.search_term,
    c.country,
    c.event_timestamp,
    
    -- Measure (Always 1 for event grain)
    1 AS event_count

FROM clickstream c
LEFT JOIN valid_customers vc ON c.customer_id = vc.customer_id
LEFT JOIN utm_dims u 
    ON MD5(CONCAT(
        COALESCE(LOWER(TRIM(c.utm_source)), 'direct'), '|',
        COALESCE(LOWER(TRIM(c.utm_medium)), 'none'), '|',
        COALESCE(LOWER(TRIM(c.utm_campaign)), 'none')
    )) = u.campaign_id

{% if is_incremental() %}
  WHERE c.event_timestamp > (SELECT MAX(event_timestamp) FROM {{ this }})
{% endif %}