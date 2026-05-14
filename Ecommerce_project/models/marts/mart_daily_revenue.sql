{{ config(
    materialized='incremental',
    unique_key='metric_date',
    on_schema_change='sync_all_columns'
) }}

with source_orders as (
    select
        order_timestamp,
        order_amount,
        loaded_at
    from {{ ref('stg_orders') }}
    where order_timestamp is not null
      and order_amount is not null
),

impacted_dates as (
    select distinct cast(order_timestamp as date) as metric_date
    from source_orders
    {% if is_incremental() %}
    where order_timestamp >= dateadd(
        hour,
        -48,
        (select coalesce(max(metric_date), '1900-01-01'::date) from {{ this }})
    )
    {% endif %}
),

daily_revenue as (
    select
        cast(order_timestamp as date) as metric_date,
        count(*) as order_count,
        sum(order_amount) as gross_revenue,
        avg(order_amount) as avg_order_value,
        max(loaded_at) as latest_source_loaded_at
    from source_orders
    where cast(order_timestamp as date) in (select metric_date from impacted_dates)
    group by 1
)

select
    metric_date,
    order_count,
    gross_revenue,
    avg_order_value,
    latest_source_loaded_at,
    current_timestamp() as loaded_at
from daily_revenue