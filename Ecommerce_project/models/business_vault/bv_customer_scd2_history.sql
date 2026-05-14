-- Business Vault customer SCD2 history derived from Raw Vault hub + satellite
{{ config(
    materialized='view'
) }}

WITH sat_history AS (
    SELECT
        h.hub_customer_key,
        h.customer_id,
        s.customer_name,
        s.email,
        s.phone,
        s.city,
        s.state,
        s.customer_created_at,
        s.hash_diff,
        s.load_timestamp AS load_dts,
        s.record_source
    FROM {{ ref('hub_customer') }} h
    INNER JOIN {{ ref('sat_customer_details') }} s
        ON h.hub_customer_key = s.hub_customer_key
),

versioned AS (
    SELECT
        hub_customer_key,
        customer_id,
        customer_name,
        email,
        phone,
        city,
        state,
        customer_created_at,
        hash_diff,
        record_source,
        load_dts,
        load_dts AS valid_from,
        LEAD(load_dts) OVER (
            PARTITION BY customer_id
            ORDER BY load_dts
        ) AS next_load_dts
    FROM sat_history
),

final AS (
    SELECT
        hub_customer_key,
        customer_id,
        customer_name,
        email,
        phone,
        city,
        state,
        customer_created_at,
        hash_diff,
        record_source,
        load_dts,
        valid_from,
        next_load_dts AS valid_to,
        CASE WHEN next_load_dts IS NULL THEN TRUE ELSE FALSE END AS is_current
    FROM versioned
)

SELECT *
FROM final
