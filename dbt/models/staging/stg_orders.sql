with raw as (
    select
        order_id,
        email,
        financial_status,
        fulfillment_status,
        currency,
        cast(total_price as numeric)      as total_price_usd,
        cast(subtotal_price as numeric)   as subtotal_price_usd,
        cast(total_tax as numeric)        as total_tax_usd,
        cast(total_discounts as numeric)  as total_discounts_usd,
        line_items_count,
        customer_id,
        parse_timestamp('%Y-%m-%dT%H:%M:%S%Ez', created_at)   as created_at,
        parse_timestamp('%Y-%m-%dT%H:%M:%S%Ez', updated_at)   as updated_at,
        parse_timestamp('%Y-%m-%dT%H:%M:%S%Ez', processed_at) as processed_at,
        parse_timestamp('%Y-%m-%dT%H:%M:%S%Ez', cancelled_at) as cancelled_at,
        _ingested_at,
        row_number() over (
            partition by order_id order by updated_at desc
        ) as _row_num
    from {{ source('shopify_raw', 'raw_orders') }}
),

deduped as (
    select * from raw where _row_num = 1
)

select
    order_id,
    email,
    customer_id,
    financial_status,
    fulfillment_status,
    currency,
    total_price_usd,
    subtotal_price_usd,
    total_tax_usd,
    total_discounts_usd,
    line_items_count,
    created_at,
    updated_at,
    processed_at,
    cancelled_at,
    date(created_at) as order_date,
    cancelled_at is not null as is_cancelled,
    _ingested_at
from deduped
