-- transformation/models/bronze/bronze_orders.sql
-- Bronze Layer: Raw orders with minimal cleaning and metadata columns.
-- Source: raw ingestion from API → S3 → loaded into raw schema.

{{ config(
    materialized='table',
    schema='bronze',
    tags=['bronze', 'orders']
) }}

with source as (
    select * from {{ source('raw', 'orders') }}
),

bronze as (
    select
        -- Primary key
        cast(id as varchar)                             as order_id,

        -- Foreign keys
        cast(user_id as varchar)                        as user_id,
        cast(product_id as varchar)                     as product_id,

        -- Order attributes
        lower(trim(status))                             as status_raw,
        cast(amount as numeric(18, 4))                  as amount_raw,
        cast(quantity as integer)                       as quantity_raw,
        lower(trim(currency))                           as currency_raw,

        -- Timestamps
        cast(created_at as timestamp with time zone)    as created_at,
        cast(updated_at as timestamp with time zone)    as updated_at,

        -- Pipeline metadata
        _ingested_at,
        _source,
        _pipeline_version,
        current_timestamp                               as _bronze_loaded_at

    from source
    where id is not null  -- Reject records with no primary key
)

select * from bronze
