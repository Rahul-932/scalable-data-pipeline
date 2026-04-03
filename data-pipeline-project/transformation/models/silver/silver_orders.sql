-- transformation/models/silver/silver_orders.sql
-- Silver Layer: Standardized, deduplicated, enriched orders.
-- Applies business rules, normalizes currencies, resolves statuses.

{{ config(
    materialized='incremental',
    schema='silver',
    unique_key='order_id',
    incremental_strategy='merge',
    tags=['silver', 'orders']
) }}

with bronze as (
    select * from {{ ref('bronze_orders') }}

    {% if is_incremental() %}
    -- Only process records updated since last run
    where created_at > (select max(created_at) from {{ this }})
    {% endif %}
),

-- Deduplicate: keep the latest version of each order
deduped as (
    select *,
        row_number() over (
            partition by order_id
            order by updated_at desc, _ingested_at desc
        ) as _row_num
    from bronze
),

-- Normalize statuses to canonical values
status_mapped as (
    select
        order_id,
        user_id,
        product_id,
        case status_raw
            when 'pending'    then 'PENDING'
            when 'confirmed'  then 'CONFIRMED'
            when 'shipped'    then 'SHIPPED'
            when 'delivered'  then 'DELIVERED'
            when 'cancelled'  then 'CANCELLED'
            when 'refunded'   then 'REFUNDED'
            else              'UNKNOWN'
        end                                 as order_status,
        amount_raw,
        quantity_raw,
        currency_raw,
        created_at,
        updated_at,
        _ingested_at,
        _bronze_loaded_at
    from deduped
    where _row_num = 1
),

-- Convert all amounts to USD (simplified; real impl calls FX rate table)
normalized as (
    select
        order_id,
        user_id,
        product_id,
        order_status,
        amount_raw                          as order_amount_local,
        currency_raw                        as order_currency,
        case currency_raw
            when 'usd' then amount_raw
            when 'eur' then amount_raw * 1.08
            when 'gbp' then amount_raw * 1.27
            when 'inr' then amount_raw * 0.012
            else amount_raw
        end                                 as order_amount_usd,
        quantity_raw                        as order_quantity,
        created_at                          as order_created_at,
        updated_at                          as order_updated_at,

        -- Derived date parts (for partitioning)
        date(created_at)                    as order_date,
        extract(year from created_at)       as order_year,
        extract(month from created_at)      as order_month,

        -- Data quality flags
        (order_status = 'UNKNOWN')          as is_unknown_status,
        (amount_raw <= 0)                   as is_zero_or_negative_amount,
        (quantity_raw <= 0)                 as is_zero_quantity,

        -- Pipeline metadata
        _ingested_at,
        _bronze_loaded_at,
        current_timestamp                   as _silver_loaded_at
    from status_mapped
    where amount_raw is not null
      and quantity_raw is not null
)

select * from normalized
