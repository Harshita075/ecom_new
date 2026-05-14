-- Satellite table for Customer details
-- Append-only satellite capturing customer attributes with change detection
{{ config(
    materialized='incremental',
    unique_key=['hub_customer_key', 'load_timestamp'],
    on_schema_change='fail'
) }}

WITH source AS (
    SELECT
        RAW_DATA:customer_id::string AS customer_id,
        RAW_DATA:name::string AS customer_name,
        RAW_DATA:email::string AS email,
        RAW_DATA:phone::string AS phone,
        RAW_DATA:city::string AS city,
        RAW_DATA:state::string AS state,
        TRY_CAST(RAW_DATA:created_at::string AS timestamp_ntz) AS customer_created_at,
        LOAD_TS,
        FILE_NAME AS record_source
    FROM {{ source('raw', 'customers_raw') }}
    {% if execute and var('start_date', false) != false %}
    WHERE LOAD_TS >= '{{ var("start_date") }}'
    {% endif %}
),

with_hashes AS (
    SELECT
        {{ dbt_utils.generate_surrogate_key(['customer_id']) }} AS hub_customer_key,
        customer_id,
        customer_name,
        email,
        phone,
        city,
        state,
        customer_created_at,
        MD5(CONCAT_WS('||',
            COALESCE(customer_name, ''),
            COALESCE(email, ''),
            COALESCE(phone, ''),
            COALESCE(city, ''),
            COALESCE(state, ''),
            COALESCE(TO_VARCHAR(customer_created_at), '')
        )) AS hash_diff,
        CAST(LOAD_TS AS DATE) AS load_date,
        LOAD_TS AS load_timestamp,
        record_source,
        CURRENT_TIMESTAMP() AS dbt_load_timestamp
    FROM source
),

-- Keep one record per customer and exact load_timestamp in case of duplicate source rows
deduped AS (
    SELECT
        *,
        ROW_NUMBER() OVER (
            PARTITION BY hub_customer_key, load_timestamp
            ORDER BY record_source
        ) AS rn
    FROM with_hashes
)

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
    load_date,
    load_timestamp,
    record_source,
    dbt_load_timestamp
FROM deduped
WHERE rn = 1

{% if is_incremental() %}
    AND load_timestamp > (SELECT COALESCE(MAX(load_timestamp), '1900-01-01'::timestamp_ntz) FROM {{ this }})
{% endif %}
