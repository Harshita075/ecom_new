-- Satellite table for Order details
-- Append-only satellite capturing order attributes with change detection
{{ config(
    materialized='incremental',
    unique_key=['hub_order_key', 'load_timestamp'],
    on_schema_change='fail'
) }}

WITH source AS (
    SELECT
        RAW_DATA:order_id::string AS order_id,
        TRY_CAST(RAW_DATA:amount::string AS number(10,2)) AS order_amount,
        RAW_DATA:status::string AS order_status,
        RAW_DATA:payment_method::string AS payment_method,
        TRY_CAST(RAW_DATA:order_time::string AS timestamp_ntz) AS order_timestamp,
        TRY_CAST(RAW_DATA:order_time::string AS date) AS order_date,
        LOAD_TS,
        FILE_NAME AS record_source
    FROM {{ source('raw', 'orders_raw') }}
    {% if execute and var('start_date', false) != false %}
    WHERE LOAD_TS >= '{{ var("start_date") }}'
    {% endif %}
),

with_hashes AS (
    SELECT
        {{ dbt_utils.generate_surrogate_key(['order_id']) }} AS hub_order_key,
        order_id,
        order_amount,
        order_status,
        payment_method,
        order_timestamp,
        order_date,
        -- Hash of descriptive columns for change detection
        MD5(CONCAT_WS('||', 
            COALESCE(TO_VARCHAR(order_amount), ''),
            COALESCE(order_status, ''),
            COALESCE(payment_method, 'NULL'),
            COALESCE(TO_VARCHAR(order_timestamp), '')
        )) AS hash_diff,
        CAST(LOAD_TS AS DATE) AS load_date,
        LOAD_TS AS load_timestamp,
        record_source,
        CURRENT_TIMESTAMP() AS dbt_load_timestamp
    FROM source
),

deduped AS (
    SELECT
        *,
        ROW_NUMBER() OVER (
            PARTITION BY hub_order_key, order_id 
            ORDER BY load_timestamp DESC
        ) AS rn
    FROM with_hashes
),

final AS (
    SELECT
        hub_order_key,
        order_id,
        order_amount,
        order_status,
        payment_method,
        order_timestamp,
        order_date,
        hash_diff,
        load_date,
        load_timestamp,
        record_source,
        dbt_load_timestamp
    FROM deduped
    WHERE rn = 1
)

SELECT * FROM final

{% if is_incremental() %}
    WHERE load_timestamp > (SELECT COALESCE(MAX(load_timestamp), '1900-01-01'::timestamp_ntz) FROM {{ this }})
{% endif %}
