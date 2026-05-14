WITH source AS (

    SELECT
        RAW_DATA,
        FILE_NAME,
        LOAD_TS
    FROM {{ source('raw', 'customers_raw') }}

),

parsed AS (

    SELECT
        RAW_DATA:customer_id::string AS customer_id,
        RAW_DATA:name::string AS customer_name,
        RAW_DATA:email::string AS email,
        RAW_DATA:phone::string AS phone,
        RAW_DATA:city::string AS city,
        RAW_DATA:state::string AS state,
        TRY_CAST(RAW_DATA:created_at::string AS timestamp_ntz) AS customer_created_at,
        FILE_NAME AS source_file_name,
        LOAD_TS AS loaded_at
    FROM source

)

SELECT
    {{ dbt_utils.generate_surrogate_key(['customer_id']) }} AS hash_customer_id,
    customer_id,
    customer_name,
    email,
    phone,
    city,
    state,
    customer_created_at,
    source_file_name,
    loaded_at
FROM parsed