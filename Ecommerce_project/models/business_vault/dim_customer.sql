-- Customer dimension with SCD Type 2 validity windows
{{ config(
    materialized='table'
) }}

SELECT
    {{ dbt_utils.generate_surrogate_key(['customer_id', 'valid_from']) }} AS customer_sk,
    customer_id,
    customer_name,
    email,
    phone,
    city,
    state,
    customer_created_at,
    valid_from,
    valid_to,
    is_current,
    load_dts,
    record_source,
    hash_diff
FROM {{ ref('bv_customer_scd2_history') }}
