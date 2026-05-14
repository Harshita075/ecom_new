{% snapshot inventory_snapshot %}
{{
  config(
    unique_key='product_id',
    strategy='check',
    check_cols=['stock_quantity', 'unit_cost']
  )
}}

select
  FILE_NAME as file_name,
  RAW_DATA:product_id::string as product_id,
  RAW_DATA:stock_quantity::number as stock_quantity,
  RAW_DATA:unit_cost::number as unit_cost,
  RAW_DATA as raw_data
from {{ source('raw', 'inventory_raw') }}

{% endsnapshot %}
