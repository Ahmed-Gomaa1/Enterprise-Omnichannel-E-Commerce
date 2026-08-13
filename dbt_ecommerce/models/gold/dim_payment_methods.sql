{{ config(
    materialized='table',
    file_format='delta'
) }}

SELECT DISTINCT
    MD5(payment_method) AS payment_method_id,
    payment_method,
    CASE
        WHEN LOWER(payment_method) IN ('credit_card', 'debit_card', 'visa', 'mastercard') THEN 'Card'
        WHEN LOWER(payment_method) IN ('apple_pay', 'google_pay', 'paypal', 'wallet') THEN 'Digital Wallet'
        WHEN LOWER(payment_method) IN ('cash_on_delivery', 'cod') THEN 'Cash'
        ELSE 'Other'
    END AS payment_type,
    CASE
        WHEN LOWER(payment_method) IN ('cash_on_delivery', 'cod') THEN FALSE
        ELSE TRUE
    END AS is_online
FROM {{ source('silver', 'payments') }}
WHERE payment_method IS NOT NULL