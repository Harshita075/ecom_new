-- Link table connecting Order and Customer entities
-- Establishes relationships between orders and customers
{{ config(
    materialized='incremental',
    unique_key='link_order_customer_key',
    on_schema_change='fail'
) }}

WITH source AS (
    SELECT
        RAW_DATA:order_id::string AS order_id,
        RAW_DATA:customer_id::string AS customer_id,
        LOAD_TS,
        FILE_NAME AS record_source
    FROM {{ source('raw', 'orders_raw') }}
    {% if execute and var('start_date', false) != false %}
    WHERE LOAD_TS >= '{{ var("start_date") }}'
    {% endif %}
),

hubs AS (
    SELECT
        {{ dbt_utils.generate_surrogate_key(['order_id']) }} AS hub_order_key,
        {{ dbt_utils.generate_surrogate_key(['customer_id']) }} AS hub_customer_key,
        {{ dbt_utils.generate_surrogate_key(['order_id', 'customer_id']) }} AS link_order_customer_key,
        order_id,
        customer_id,
        CAST(LOAD_TS AS DATE) AS load_date,
        LOAD_TS AS load_timestamp,
        record_source
    FROM source
)

SELECT
    link_order_customer_key,
    hub_order_key,
    hub_customer_key,
    order_id,
    customer_id,
    load_date,
    load_timestamp,
    record_source,
    CURRENT_TIMESTAMP() AS dbt_load_timestamp
FROM hubs

{% if is_incremental() %}
    WHERE load_timestamp > (SELECT COALESCE(MAX(load_timestamp), '1900-01-01'::timestamp_ntz) FROM {{ this }})
{% endif %}
