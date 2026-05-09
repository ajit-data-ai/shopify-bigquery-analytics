/*
    Daily sales summary.
    Grain: one row per calendar day.
    Used by the revenue dashboard and weekly finance report.
*/

with orders as (
    select * from {{ ref('stg_orders') }}
    where not is_cancelled
      and financial_status = 'paid'
),

daily as (
    select
        order_date,
        count(distinct order_id)                        as order_count,
        count(distinct customer_id)                     as unique_customers,
        sum(total_price_usd)                            as gross_revenue_usd,
        sum(total_discounts_usd)                        as total_discounts_usd,
        sum(total_tax_usd)                              as total_tax_usd,
        sum(total_price_usd - total_discounts_usd)      as net_revenue_usd,
        round(avg(total_price_usd), 2)                  as avg_order_value_usd,
        sum(line_items_count)                           as total_items_sold
    from orders
    group by order_date
)

select
    *,
    sum(gross_revenue_usd) over (
        order by order_date rows between unbounded preceding and current row
    ) as cumulative_revenue_usd,
    round(
        gross_revenue_usd / nullif(
            lag(gross_revenue_usd) over (order by order_date), 0
        ) - 1, 4
    ) as revenue_day_over_day_pct
from daily
order by order_date
