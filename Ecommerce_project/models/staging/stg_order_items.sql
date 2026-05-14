WITH source AS (

    SELECT
        RAW_DATA,
        LOAD_TS
    FROM ECOMMERCE_RAW.LANDING.orders_raw

),

flattened AS (

    SELECT
        RAW_DATA:order_id::string AS order_id,
        item.value:product_id::string AS product_id,
        item.value:product_name::string AS product_name,
        TRY_CAST(item.value:quantity::string AS integer) AS quantity,
        TRY_CAST(item.value:unit_price::string AS number(10,2)) AS unit_price,
        LOAD_TS AS loaded_at
    FROM source,
    LATERAL FLATTEN(input => RAW_DATA:items) item

)

SELECT
    MD5(CONCAT_WS('||', COALESCE(TO_VARCHAR(order_id), ''), COALESCE(TO_VARCHAR(product_id), ''))) AS hash_order_item_id,
    MD5(COALESCE(TO_VARCHAR(order_id), '')) AS hash_order_id,
    order_id,
    product_id,
    product_name,
    quantity,
    unit_price,
    quantity * unit_price AS line_total,
    loaded_at
FROM flattened