-- transformation/models/gold/gold_daily_revenue.sql
-- Gold Layer: Daily revenue KPI mart.
-- Business-ready aggregation consumed by dashboards and analysts.

{{ config(
    materialized='table',
    schema='gold',
    tags=['gold', 'revenue', 'kpis']
) }}

with silver_orders as (
    select * from {{ ref('silver_orders') }}
    where order_status not in ('CANCELLED', 'REFUNDED')
      and not is_zero_or_negative_amount
      and not is_zero_quantity
),

daily_agg as (
    select
        order_date,
        order_year,
        order_month,

        -- Volume metrics
        count(distinct order_id)                    as total_orders,
        count(distinct user_id)                     as unique_customers,

        -- Revenue metrics (USD)
        sum(order_amount_usd)                       as gross_revenue_usd,
        avg(order_amount_usd)                       as avg_order_value_usd,
        min(order_amount_usd)                       as min_order_value_usd,
        max(order_amount_usd)                       as max_order_value_usd,

        -- Quantity metrics
        sum(order_quantity)                         as total_units_sold,
        avg(order_quantity)                         as avg_units_per_order,

        -- Status breakdown
        count(*) filter (where order_status = 'DELIVERED')  as delivered_orders,
        count(*) filter (where order_status = 'SHIPPED')    as shipped_orders,
        count(*) filter (where order_status = 'PENDING')    as pending_orders,
        count(*) filter (where order_status = 'CONFIRMED')  as confirmed_orders,

        -- Data quality
        sum(case when is_unknown_status then 1 else 0 end)  as unknown_status_count,

        -- Pipeline metadata
        max(_silver_loaded_at)                      as _max_silver_loaded_at,
        current_timestamp                           as _gold_loaded_at

    from silver_orders
    group by order_date, order_year, order_month
),

with_mom_growth as (
    select
        *,
        lag(gross_revenue_usd) over (order by order_date)   as prev_day_revenue_usd,
        lag(total_orders)      over (order by order_date)   as prev_day_orders,

        -- Month-over-month revenue growth %
        round(
            100.0 * (gross_revenue_usd - lag(gross_revenue_usd) over (order by order_date))
            / nullif(lag(gross_revenue_usd) over (order by order_date), 0),
            2
        )                                                   as revenue_growth_pct,

        -- 7-day rolling average revenue
        avg(gross_revenue_usd) over (
            order by order_date
            rows between 6 preceding and current row
        )                                                   as revenue_7d_rolling_avg,

        -- Cumulative revenue (month-to-date)
        sum(gross_revenue_usd) over (
            partition by order_year, order_month
            order by order_date
            rows between unbounded preceding and current row
        )                                                   as revenue_mtd_usd

    from daily_agg
)

select * from with_mom_growth
order by order_date desc
