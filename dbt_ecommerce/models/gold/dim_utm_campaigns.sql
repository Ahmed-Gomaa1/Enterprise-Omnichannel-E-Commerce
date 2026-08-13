{{ config(
    materialized='table',
    file_format='delta'
) }}

SELECT DISTINCT
    -- Surrogate Key: Hash of the full UTM trio ensures unique IDs even if source strings have casing issues
    md5(concat(
        coalesce(lower(trim(utm_source)), 'direct'), '|',
        coalesce(lower(trim(utm_medium)), 'none'), '|',
        coalesce(lower(trim(utm_campaign)), 'none')
    )) AS campaign_id,

    -- Cleaned Source Attributes
    coalesce(lower(trim(utm_source)), 'direct') AS utm_source,
    coalesce(lower(trim(utm_medium)), 'none') AS utm_medium,
    coalesce(lower(trim(utm_campaign)), 'none') AS utm_campaign,

    -- Derived Business Attribute (Crucial for grouping paid vs organic)
    CASE 
        WHEN lower(trim(utm_medium)) IN ('cpc', 'paid_search', 'paid_social', 'display', 'ppc') THEN 'Paid'
        WHEN lower(trim(utm_medium)) IN ('organic', 'seo', 'referral', 'affiliate') THEN 'Organic'
        WHEN lower(trim(utm_medium)) IN ('email', 'newsletter', 'sms') THEN 'Email/SMS'
        WHEN lower(trim(utm_medium)) IN ('social', 'facebook', 'instagram', 'tiktok') THEN 'Social'
        ELSE 'Other'
    END AS channel_type

FROM {{ source('silver', 'clickstream_events') }}
WHERE utm_source IS NOT NULL OR utm_medium IS NOT NULL