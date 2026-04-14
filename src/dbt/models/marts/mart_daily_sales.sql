-- models/marts/mart_daily_sales.sql
-- Daily sales aggregation mart — powers the hourly-refreshed Power BI dashboard
-- Materialized as table, clustered on event_date for fast date-range queries

{{
  config(
    materialized = 'table',
    cluster_by   = ['event_date'],
    post_hook    = "ALTER TABLE {{ this }} CLUSTER BY (event_date)"
  )
}}

with sales as (
    select * from {{ source('staging', 'stg_sales') }}
    where event_timestamp >= dateadd(day, -90, current_date())  -- rolling 90-day window
),

daily_agg as (
    select
        event_date,
        store_id,
        channel,

        -- Volume metrics
        count(distinct transaction_id)  as transaction_count,
        count(distinct customer_id)     as unique_customers,
        sum(quantity)                   as units_sold,

        -- Revenue metrics
        sum(gross_revenue)              as gross_revenue,
        sum(discount_amount)            as total_discounts,
        sum(net_revenue)                as net_revenue,

        -- Per-transaction averages
        avg(net_revenue)                as avg_transaction_value,
        avg(quantity)                   as avg_units_per_transaction,
        avg(discount_pct)               as avg_discount_pct,

        -- Top product by revenue (for quick dashboard insight)
        max_by(product_id, net_revenue) as top_product_by_revenue,

        -- Freshness tracking
        max(_snowpipe_loaded_at)        as last_loaded_at

    from sales
    group by 1, 2, 3
),

with_mom_growth as (
    select
        d.*,
        -- Month-over-month net revenue growth
        lag(net_revenue, 30) over (
            partition by store_id, channel
            order by event_date
        ) as net_revenue_30d_ago,

        case
            when lag(net_revenue, 30) over (
                partition by store_id, channel order by event_date
            ) > 0
            then round(
                (net_revenue - lag(net_revenue, 30) over (
                    partition by store_id, channel order by event_date
                )) / lag(net_revenue, 30) over (
                    partition by store_id, channel order by event_date
                ) * 100, 2
            )
            else null
        end as revenue_growth_pct_30d

    from daily_agg d
)

select * from with_mom_growth
