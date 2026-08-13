{{ config(
    materialized='table',
    file_format='delta'
) }}

SELECT
    customer_id,
    full_name,
    first_name,
    last_name,
    email,
    phone_number,
    city,
    country,
    loyalty_tier,
    signup_channel,
    created_at AS customer_since,
    updated_at AS profile_last_updated
FROM {{ source('silver', 'customers') }}
WHERE customer_id IS NOT NULL

UNION ALL

-- Add an "Unknown" customer for orphaned streaming events
SELECT 
    -1 AS customer_id,
    'Unknown' AS full_name,
    'Unknown' AS first_name,
    'Unknown' AS last_name,
    'unknown@example.com' AS email,
    NULL AS phone_number,
    'Unknown' AS city,
    'Unknown' AS country,
    'BRONZE' AS loyalty_tier,
    'SYSTEM' AS signup_channel,
    CURRENT_TIMESTAMP() AS customer_since,
    CURRENT_TIMESTAMP() AS profile_last_updated