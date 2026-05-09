/*
    Customer lifetime value model.
    Grain: one row per customer.

    LTV segmentation:
      - champions:   purchased recently, high frequency, high spend
      - loyal:       high frequency, moderate spend
      - at_risk:     used to purchase but haven't recently
      - new:         first order within last 30 days
*/

with orders as (
    select * from {{ ref('stg_orders') }}
    where not is_cancelled and financial_status = 'paid'
),

customers as (
    select * from {{ ref('stg_customers') }}
),

order_stats as (
    select
        customer_id,
        count(distinct order_id)                        as total_orders,
        sum(total_price_usd)                            as lifetime_value_usd,
        round(avg(total_price_usd), 2)                  as avg_order_value_usd,
        min(created_at)                                 as first_order_at,
        max(created_at)                                 as last_order_at,
        date_diff(current_date(), max(date(created_at)), day) as days_since_last_order,
        date_diff(max(date(created_at)), min(date(created_at)), day) as customer_lifespan_days
    from orders
    group by customer_id
),

joined as (
    select
        c.customer_id,
        c.email,
        c.full_name,
        c.country,
        c.accepts_marketing,
        coalesce(o.total_orders, 0)         as total_orders,
        coalesce(o.lifetime_value_usd, 0)   as lifetime_value_usd,
        coalesce(o.avg_order_value_usd, 0)  as avg_order_value_usd,
        o.first_order_at,
        o.last_order_at,
        o.days_since_last_order,
        o.customer_lifespan_days,

        case
            when o.customer_id is null then 'no_purchases'
            when o.days_since_last_order <= 30 and o.total_orders = 1 then 'new'
            when o.days_since_last_order <= 90 and o.total_orders >= 3 then 'champion'
            when o.days_since_last_order <= 180 and o.total_orders >= 2 then 'loyal'
            when o.days_since_last_order > 180 then 'at_risk'
            else 'occasional'
        end                                 as ltv_segment

    from customers c
    left join order_stats o on c.customer_id = o.customer_id
)

select * from joined
