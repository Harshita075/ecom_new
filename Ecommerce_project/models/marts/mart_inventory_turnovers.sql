{{ config(
    materialized='incremental',
    unique_key='metric_date',
    on_schema_change='sync_all_columns'
) }}

with inventory_versions as (
    select
        cast(dbt_valid_from as date) as metric_date,
        dbt_valid_from,
        product_id,
        stock_quantity,
        unit_cost,
        stock_quantity * unit_cost as inventory_value
    from {{ ref('inventory_snapshot') }}
    where dbt_valid_from is not null
),

revenue_by_day as (
    select
        metric_date,
        order_count,
        gross_revenue,
        avg_order_value,
        latest_source_loaded_at
    from {{ ref('mart_daily_revenues') }}
),

inventory_impacted_dates as (
    select distinct metric_date
    from inventory_versions
    {% if is_incremental() %}
    where dbt_valid_from >= dateadd(
        hour,
        -48,
        (select coalesce(max(metric_date), '1900-01-01'::date) from {{ this }})
    )
    {% endif %}
),

revenue_impacted_dates as (
    select distinct metric_date
    from revenue_by_day
    {% if is_incremental() %}
    where metric_date >= dateadd(
        hour,
        -48,
        (select coalesce(max(metric_date), '1900-01-01'::date) from {{ this }})
    )
    {% endif %}
),

impacted_dates as (
    select metric_date from inventory_impacted_dates
    union
    select metric_date from revenue_impacted_dates
),

daily_inventory as (
    select
        metric_date,
        sum(stock_quantity) as total_stock_quantity,
        sum(inventory_value) as total_inventory_value,
        count(distinct product_id) as active_product_count,
        max(dbt_valid_from) as latest_snapshot_at
    from inventory_versions
    where metric_date in (select metric_date from impacted_dates)
    group by 1
),

daily_revenue as (
    select
        metric_date,
        order_count,
        gross_revenue,
        avg_order_value,
        latest_source_loaded_at
    from revenue_by_day
    where metric_date in (select metric_date from impacted_dates)
)

select
    i.metric_date,
    coalesce(r.order_count, 0) as order_count,
    coalesce(r.gross_revenue, 0) as gross_revenue,
    r.avg_order_value,
    i.total_stock_quantity,
    i.total_inventory_value,
    case
        when coalesce(i.total_inventory_value, 0) = 0 then null
        else round(coalesce(r.gross_revenue, 0) / i.total_inventory_value, 4)
    end as inventory_turnover_ratio,
    i.active_product_count,
    i.latest_snapshot_at,
    r.latest_source_loaded_at as latest_revenue_loaded_at,
    current_timestamp() as loaded_at
from daily_inventory i
left join daily_revenue r
    on i.metric_date = r.metric_date