-- Hub table for Customer entities
-- Contains customer business keys with load metadata
{{ config(
    materialized='incremental',
    unique_key='hub_customer_key',
    on_schema_change='fail'
) }}

WITH source AS (
    SELECT
        RAW_DATA:customer_id::string AS customer_id,
        LOAD_TS,
        FILE_NAME AS record_source
    FROM {{ source('raw', 'customers_raw') }}
    {% if execute and var('start_date', false) != false %}
    WHERE LOAD_TS >= '{{ var("start_date") }}'
    {% endif %}
),

with_keys AS (
    SELECT
        {{ dbt_utils.generate_surrogate_key(['customer_id']) }} AS hub_customer_key,
        customer_id,
        CAST(LOAD_TS AS DATE) AS load_date,
        LOAD_TS AS load_timestamp,
        record_source,
        CURRENT_TIMESTAMP() AS dbt_load_timestamp
    FROM source
)

SELECT * FROM with_keys

{% if is_incremental() %}
    WHERE load_timestamp > (SELECT COALESCE(MAX(load_timestamp), '1900-01-01'::timestamp_ntz) FROM {{ this }})
{% endif %}
