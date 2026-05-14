-- Hub table for Order entities
-- Contains order business keys with load metadata
{{ config(
    materialized='incremental',
    unique_key='hub_order_key',
    on_schema_change='fail'
) }}

WITH source AS (
    SELECT
        RAW_DATA:order_id::string AS order_id,
        LOAD_TS,
        FILE_NAME AS record_source
    FROM {{ source('raw', 'orders_raw') }}
    {% if execute and var('start_date', false) != false %}
    WHERE LOAD_TS >= '{{ var("start_date") }}'
    {% endif %}
),

with_keys AS (
    SELECT
        {{ dbt_utils.generate_surrogate_key(['order_id']) }} AS hub_order_key,
        order_id,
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
