{{ config(
    materialized='table',
    file_format='delta'
) }}

WITH daily_events AS (
    SELECT
        d.date_day,
        f.event_type,
        COUNT(DISTINCT f.session_id) AS unique_sessions,
        COUNT(f.event_id) AS total_events
    FROM {{ ref('fact_clickstream') }} f
    JOIN {{ ref('dim_date') }} d ON f.date_key = d.date_key
    GROUP BY 1, 2
)

SELECT
    date_day,
    MAX(CASE WHEN event_type = 'page_view' THEN unique_sessions ELSE 0 END) AS top_of_funnel_sessions,
    MAX(CASE WHEN event_type = 'add_to_cart' THEN unique_sessions ELSE 0 END) AS mid_funnel_sessions,
    MAX(CASE WHEN event_type = 'purchase' THEN unique_sessions ELSE 0 END) AS bottom_of_funnel_sessions,
    -- Calculate Conversion Rate
    ROUND(
        (MAX(CASE WHEN event_type = 'purchase' THEN unique_sessions ELSE 0 END) * 100.0) / 
        NULLIF(MAX(CASE WHEN event_type = 'page_view' THEN unique_sessions ELSE 0 END), 0), 
        2
    ) AS conversion_rate_pct
FROM daily_events
GROUP BY date_day
ORDER BY date_day DESC