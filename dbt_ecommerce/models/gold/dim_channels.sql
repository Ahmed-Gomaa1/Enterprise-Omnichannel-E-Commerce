{{ config(
    materialized='table',
    file_format='delta'
) }}

-- Combine batch order sources and streaming platforms into unified channels
WITH batch_channels AS (
    SELECT DISTINCT
        MD5(order_source) AS channel_id,
        order_source AS channel_name,
        CASE
            WHEN LOWER(order_source) IN ('ios app', 'android app', 'desktop web', 'mobile web') THEN 'Digital'
            ELSE 'Physical / Retail'
        END AS channel_category
    FROM {{ source('silver', 'orders') }}
    WHERE order_source IS NOT NULL
),
stream_channels AS (
    SELECT DISTINCT
        MD5(platform) AS channel_id,
        platform AS channel_name,
        'Digital / Omnichannel Stream' AS channel_category
    FROM {{ source('silver', 'clickstream_events') }}
    WHERE platform IS NOT NULL
)
SELECT * FROM batch_channels
UNION
SELECT * FROM stream_channels